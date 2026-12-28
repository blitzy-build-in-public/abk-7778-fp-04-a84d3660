package docker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	mobyclient "github.com/moby/moby/client"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// testClient builds a Client for one socket path, failing rather than returning:
// New does no I/O, so a failure here is a fault in the test.
func testClient(t *testing.T, socketPath string) *Client {
	t.Helper()
	client, err := New(config.Docker{SocketPath: socketPath})
	if err != nil {
		t.Fatalf("New(SocketPath=%q): %v", socketPath, err)
	}
	return client
}

// absentSocketPath is a socket inside a directory nothing listens on, so every
// daemon operation has to answer "runtime unavailable" without a dial.
func absentSocketPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "docker.sock")
}

// assertDockerError checks that err is this package's Error with the wanted code
// and, when wantVerb is set, the wanted verb, and returns it to the caller.
func assertDockerError(t *testing.T, err error, wantCode Code, wantVerb Verb) *Error {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want a *docker.Error with code %q", wantCode)
	}
	var dockerErr *Error
	if !errors.As(err, &dockerErr) {
		t.Fatalf("error = %v (%T), want a *docker.Error", err, err)
	}
	if dockerErr.Code != wantCode {
		t.Fatalf("error code = %q, want %q (error: %v)", dockerErr.Code, wantCode, err)
	}
	if wantVerb != "" && dockerErr.Verb != wantVerb {
		t.Errorf("error verb = %q, want %q", dockerErr.Verb, wantVerb)
	}
	return dockerErr
}

// removeVerb takes one verb out of the closed set for the duration of a test and
// puts it back when the test ends. Tests that call it must not run in parallel:
// the verb set is package state.
func removeVerb(t *testing.T, verb Verb) {
	t.Helper()
	if _, ok := allowedVerbs[verb]; !ok {
		t.Fatalf("verb %q is not in the allowed set to begin with", verb)
	}
	delete(allowedVerbs, verb)
	t.Cleanup(func() { allowedVerbs[verb] = struct{}{} })
}

// ---------------------------------------------------------------------------
// The socket path the client is built from
// ---------------------------------------------------------------------------

// TestHostForNormalisesSocketPaths pins the host string the SDK client is given:
// a bare path is a filesystem socket and gets its scheme, a value that already
// names one passes through so a tcp:// target stays usable, and an empty path
// falls back to the default socket.
func TestHostForNormalisesSocketPaths(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"/var/run/docker.sock":        "unix:///var/run/docker.sock",
		"  /run/docker.sock  ":        "unix:///run/docker.sock",
		"/tmp/fleetview/docker.sock":  "unix:///tmp/fleetview/docker.sock",
		"/tmp/fleet view/docker.sock": "unix:///tmp/fleet view/docker.sock",
		"unix:///var/run/docker.sock": "unix:///var/run/docker.sock",
		"tcp://127.0.0.1:2375":        "tcp://127.0.0.1:2375",
		"":                            "unix://" + config.DefaultDockerSocketPath,
		"   ":                         "unix://" + config.DefaultDockerSocketPath,
	}
	for path, want := range cases {
		if got := hostFor(path); got != want {
			t.Errorf("hostFor(%q) = %q, want %q", path, got, want)
		}
	}
}

// TestUnixSocketPathRecognisesOnlyFilesystemSockets pins the fast path: only a
// filesystem socket is looked for on disk. A tcp:// target has no file, so the
// dial's own error is the only evidence there can be.
func TestUnixSocketPathRecognisesOnlyFilesystemSockets(t *testing.T) {
	t.Parallel()

	cases := []struct {
		socketPath string
		wantPath   string
		wantOK     bool
	}{
		{socketPath: "/var/run/docker.sock", wantPath: "/var/run/docker.sock", wantOK: true},
		{socketPath: "unix:///var/run/docker.sock", wantPath: "/var/run/docker.sock", wantOK: true},
		{socketPath: "UNIX:///run/docker.sock", wantPath: "/run/docker.sock", wantOK: true},
		{socketPath: "tcp://127.0.0.1:2375"},
		{socketPath: "unix://"},
		{socketPath: ""},
		{socketPath: "   "},
	}
	for _, tc := range cases {
		path, ok := unixSocketPath(tc.socketPath)
		if ok != tc.wantOK || path != tc.wantPath {
			t.Errorf("unixSocketPath(%q) = (%q, %t), want (%q, %t)", tc.socketPath, path, ok, tc.wantPath, tc.wantOK)
		}
	}
}

// TestNewDoesNoIOAndPinsNoAPIVersion proves the two properties New exists for: a
// host without Docker still builds a client, and nothing pinned an API version.
//
// The SDK's negotiation state is unexported, so what is asserted here is what is
// observable: the socket was not created or looked for, DaemonHost carries the
// configured path, and ClientVersion still reports the client's own maximum —
// which is what an unnegotiated client reports until its first request. The AST
// tests below make the other half permanent by proving New passes WithHost and
// no other option.
func TestNewDoesNoIOAndPinsNoAPIVersion(t *testing.T) {
	t.Parallel()

	socketPath := absentSocketPath(t)
	client, err := New(config.Docker{SocketPath: socketPath})
	if err != nil {
		t.Fatalf("New with no daemon: %v", err)
	}
	if _, statErr := os.Stat(socketPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("os.Stat(%q) = %v, want the socket left absent", socketPath, statErr)
	}
	if got := client.SocketPath(); got != socketPath {
		t.Errorf("SocketPath() = %q, want %q", got, socketPath)
	}
	if client.Policy() == nil {
		t.Error("Policy() = nil, want the policy built from the configuration")
	}
	if got, want := client.cli.DaemonHost(), "unix://"+socketPath; got != want {
		t.Errorf("DaemonHost() = %q, want %q", got, want)
	}
	if got := client.cli.ClientVersion(); got != mobyclient.MaxAPIVersion {
		t.Errorf("ClientVersion() = %q, want the unnegotiated maximum %q", got, mobyclient.MaxAPIVersion)
	}
}

// TestNewDefaultsTheSocketPathWhenNoneIsConfigured covers the effective path:
// config.Docker.Allowlist substitutes the default, and the client reports the
// path it actually dials rather than the empty string it was handed.
func TestNewDefaultsTheSocketPathWhenNoneIsConfigured(t *testing.T) {
	t.Parallel()

	client, err := New(config.Docker{})
	if err != nil {
		t.Fatalf("New with no socket configured: %v", err)
	}
	if got := client.SocketPath(); got != config.DefaultDockerSocketPath {
		t.Errorf("SocketPath() = %q, want %q", got, config.DefaultDockerSocketPath)
	}
	if got, want := client.cli.DaemonHost(), "unix://"+config.DefaultDockerSocketPath; got != want {
		t.Errorf("DaemonHost() = %q, want %q", got, want)
	}
}

// TestNewRefusesAnUnparsableDaemonHost covers the one failure New can have: a
// host string the SDK cannot parse. It is a configuration fault, reported at
// construction rather than at the first container action.
func TestNewRefusesAnUnparsableDaemonHost(t *testing.T) {
	t.Parallel()

	client, err := New(config.Docker{SocketPath: "unix://"})
	if err == nil {
		t.Fatalf("New(SocketPath=%q) = %+v, want an error", "unix://", client)
	}
	if client != nil {
		t.Errorf("New returned %+v beside the error, want nil", client)
	}
	if !strings.Contains(err.Error(), "docker: building the daemon client") {
		t.Errorf("error = %q, want it to name what was being built", err)
	}
}

// TestNewRefusesAnUncompilableImageAllowlist covers the other construction
// failure: the host's image allowlist does not compile, so the policy cannot be
// built and the client is refused at construction rather than at the first pull.
func TestNewRefusesAnUncompilableImageAllowlist(t *testing.T) {
	t.Parallel()

	client, err := New(config.Docker{ImageAllowlist: []string{"([a-z"}})
	if err == nil {
		t.Fatalf("New with an uncompilable image allowlist = %+v, want an error", client)
	}
	if client != nil {
		t.Errorf("New returned %+v beside the error, want nil", client)
	}
	if !strings.Contains(err.Error(), "docker: building the pull policy") {
		t.Errorf("error = %q, want it to name what was being built", err)
	}
}

// ---------------------------------------------------------------------------
// A daemon that is not there
// ---------------------------------------------------------------------------

// TestEveryOperationAnswersRuntimeUnavailableWithoutASocket is the plan 0.3.3
// behaviour proven with no daemon: each of the seven operations answers
// CodeRuntimeUnavailable, the error wraps ErrRuntimeUnavailable so IsUnavailable
// says so, and the answer came from the stat fast path rather than a dial.
func TestEveryOperationAnswersRuntimeUnavailableWithoutASocket(t *testing.T) {
	t.Parallel()

	socketPath := absentSocketPath(t)
	client := testClient(t, socketPath)
	ctx := context.Background()

	// A container id and an image reference no error may quote back: plan 0.4.3
	// keeps a request payload out of every message this package builds, so the
	// assertions below look for them by name.
	const (
		containerID = "fixture-container-id-2f4c"
		reference   = "nginx:1.27"
	)

	operations := map[string]struct {
		verb Verb
		call func() error
	}{
		"List": {
			verb: VerbContainerList,
			call: func() error { _, err := client.List(ctx); return err },
		},
		"Inspect": {
			verb: VerbContainerInspect,
			call: func() error { _, err := client.Inspect(ctx, containerID); return err },
		},
		"Logs": {
			verb: VerbContainerInspect, // the inspect step is what finds the socket
			call: func() error { _, err := client.Logs(ctx, containerID, LogOptions{Follow: true}); return err },
		},
		"Start": {
			verb: VerbContainerInspect,
			call: func() error { _, err := client.Start(ctx, containerID); return err },
		},
		"Stop": {
			verb: VerbContainerInspect,
			call: func() error { _, err := client.Stop(ctx, containerID); return err },
		},
		"Restart": {
			verb: VerbContainerInspect,
			call: func() error { _, err := client.Restart(ctx, containerID); return err },
		},
		"Pull": {
			verb: VerbImagePull,
			call: func() error { _, err := client.Pull(ctx, reference, nil); return err },
		},
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := operation.call()
			assertDockerError(t, err, CodeRuntimeUnavailable, operation.verb)
			if !IsUnavailable(err) {
				t.Errorf("IsUnavailable(%v) = false, want true", err)
			}
			if !strings.Contains(err.Error(), "socket "+socketPath) {
				t.Errorf("error = %q, want the stat fast path to name the socket", err)
			}
			if !strings.Contains(err.Error(), "no such file or directory") {
				t.Errorf("error = %q, want the missing-socket cause", err)
			}
			if strings.Contains(err.Error(), containerID) || strings.Contains(err.Error(), reference) {
				t.Errorf("error = %q, want no part of the request echoed into it", err)
			}
		})
	}
}

// TestDirectoryAtTheSocketPathIsReportedUnavailable covers the other fast-path
// answer: something is there, but it is not a socket, so there is nothing to
// dial and the agent must not try.
func TestDirectoryAtTheSocketPathIsReportedUnavailable(t *testing.T) {
	t.Parallel()

	socketPath := t.TempDir()
	client := testClient(t, socketPath)

	_, err := client.List(context.Background())
	assertDockerError(t, err, CodeRuntimeUnavailable, VerbContainerList)
	if !strings.Contains(err.Error(), "is a directory") {
		t.Errorf("error = %q, want it to say the socket path is a directory", err)
	}
}

// TestRefusedConnectionIsReportedUnavailable proves the second half of the
// classification with a real dial: a port with nothing behind it. No file can be
// looked for on a tcp:// target, so this is the dial's own error being read.
func TestRefusedConnectionIsReportedUnavailable(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot bind a loopback port on this host: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the loopback listener: %v", err)
	}

	client := testClient(t, "tcp://"+address)
	_, err = client.List(context.Background())
	assertDockerError(t, err, CodeRuntimeUnavailable, VerbContainerList)
	if !IsUnavailable(err) {
		t.Errorf("IsUnavailable(%v) = false, want true", err)
	}
	// The SDK replaces the dial's refusal with its own "cannot connect" error, so
	// its connection-failure signal is what the classification reads here.
	if !mobyclient.IsErrConnectionFailed(err) {
		t.Errorf("error = %q, want the SDK's connection-failure signal in the chain", err)
	}
}

// TestStaleUnixSocketIsReportedUnavailable covers a socket file left behind by a
// daemon that stopped: the stat succeeds, the dial is refused, and the operation
// still answers "runtime unavailable" rather than a daemon error.
func TestStaleUnixSocketIsReportedUnavailable(t *testing.T) {
	t.Parallel()

	socketPath := filepath.Join(t.TempDir(), "docker.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Skipf("cannot bind a unix socket on this host: %v", err)
	}
	// Keep the socket file after the listener goes, which is exactly the state a
	// crashed daemon leaves behind.
	unixListener, ok := listener.(*net.UnixListener)
	if !ok {
		t.Fatalf("net.Listen(unix) returned %T, want *net.UnixListener", listener)
	}
	unixListener.SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the unix listener: %v", err)
	}

	client := testClient(t, socketPath)
	_, err = client.List(context.Background())
	assertDockerError(t, err, CodeRuntimeUnavailable, VerbContainerList)
	if !mobyclient.IsErrConnectionFailed(err) {
		t.Errorf("error = %q, want the refused dial to reach the SDK's connection-failure signal", err)
	}
}

// TestInspectRefusesABlankContainerID pins the check that keeps an empty id away
// from the daemon, which some daemons read as "the first container". The absence
// of the socket proves the check runs before anything dials: the error is the
// blank-id refusal, not runtime_unavailable.
func TestInspectRefusesABlankContainerID(t *testing.T) {
	t.Parallel()

	client := testClient(t, absentSocketPath(t))
	ctx := context.Background()

	for _, id := range []string{"", "   ", "\t\n"} {
		_, err := client.Inspect(ctx, id)
		dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerInspect)
		if !strings.Contains(dockerErr.Error(), "empty container id") {
			t.Errorf("Inspect(%q) error = %q, want it to name the empty id", id, dockerErr)
		}
		if IsUnavailable(err) {
			t.Errorf("Inspect(%q) error = %v, want a refusal rather than unavailability", id, err)
		}

		_, err = client.Start(ctx, id)
		dockerErr = assertDockerError(t, err, CodeDaemonError, VerbContainerInspect)
		if !strings.Contains(dockerErr.Error(), "empty container id") {
			t.Errorf("Start(%q) error = %q, want it to name the empty id", id, dockerErr)
		}
	}
}

// TestPullValidatesTheReferenceBeforeTouchingTheDaemon is the plan 0.4.3
// ordering, proven by the socket's absence: a refused reference answers
// invalid_reference rather than runtime_unavailable, so the policy ran before
// the preflight and the daemon was never in the picture.
func TestPullValidatesTheReferenceBeforeTouchingTheDaemon(t *testing.T) {
	t.Parallel()

	client := testClient(t, absentSocketPath(t))

	for _, reference := range []string{
		"nginx; rm -rf /",
		"NGINX",
		"nginx//x",
		"ghcr.io/team/app",
		"   ",
		"",
	} {
		_, err := client.Pull(context.Background(), reference, nil)
		dockerErr := assertDockerError(t, err, CodeInvalidReference, VerbImagePull)
		if !errors.Is(err, ErrInvalidReference) && !errors.Is(err, ErrEmptyReference) && !errors.Is(err, ErrRegistryNotAllowed) {
			t.Errorf("Pull(%q) error = %v, want it to wrap the policy's own sentinel", reference, err)
		}
		if IsUnavailable(err) {
			t.Errorf("Pull(%q) error = %v, want the policy refusal rather than unavailability", reference, err)
		}
		if !strings.Contains(dockerErr.Error(), "docker: ImagePull: invalid_reference") {
			t.Errorf("Pull(%q) error = %q, want the verb and code in the message", reference, dockerErr)
		}
		// Plan 0.4.3: a refused reference is named by reason and never echoed, so
		// a rejection cannot be mistaken for a command a reader could copy.
		if trimmed := strings.TrimSpace(reference); trimmed != "" && strings.Contains(dockerErr.Error(), trimmed) {
			t.Errorf("Pull(%q) error = %q, want the refused reference left out of it", reference, dockerErr)
		}
	}
}

// TestPullFailsClosedWithoutAPolicy covers the zero Client: a missing policy
// refuses every reference instead of admitting one, and it refuses before the
// missing connection is touched.
func TestPullFailsClosedWithoutAPolicy(t *testing.T) {
	t.Parallel()

	var client Client
	_, err := client.Pull(context.Background(), "nginx:1.27", nil)
	assertDockerError(t, err, CodeInvalidReference, VerbImagePull)
	if !errors.Is(err, ErrRegistryNotAllowed) {
		t.Errorf("Pull error = %v, want it to wrap ErrRegistryNotAllowed", err)
	}
}

// ---------------------------------------------------------------------------
// The verb gate over every daemon call
// ---------------------------------------------------------------------------

// TestEveryDaemonCallIsGatedByItsVerb is the belt-and-braces proof: taking a
// verb out of allowlist.go's closed set disables the call that makes it rather
// than leaving it reachable. The socket is absent, so a call that got past its
// gate would answer runtime_unavailable — verb_not_allowed is therefore the gate
// speaking. The test mutates the package's verb set and so must not run in
// parallel.
func TestEveryDaemonCallIsGatedByItsVerb(t *testing.T) {
	ctx := context.Background()
	client := testClient(t, absentSocketPath(t))

	operations := []struct {
		verb Verb
		call func() error
	}{
		{VerbContainerList, func() error { _, err := client.List(ctx); return err }},
		{VerbContainerInspect, func() error { _, err := client.Inspect(ctx, "web-1"); return err }},
		{VerbContainerLogs, func() error { _, err := client.Logs(ctx, "web-1", LogOptions{}); return err }},
		{VerbContainerStart, func() error { _, err := client.Start(ctx, "web-1"); return err }},
		{VerbContainerStop, func() error { _, err := client.Stop(ctx, "web-1"); return err }},
		{VerbContainerRestart, func() error { _, err := client.Restart(ctx, "web-1"); return err }},
		{VerbImagePull, func() error { _, err := client.Pull(ctx, "nginx:1.27", nil); return err }},
	}
	if len(operations) != len(Verbs()) {
		t.Fatalf("this test covers %d verbs, want all %d of them", len(operations), len(Verbs()))
	}

	for _, operation := range operations {
		t.Run(string(operation.verb), func(t *testing.T) {
			removeVerb(t, operation.verb)

			err := operation.call()
			assertDockerError(t, err, CodeVerbNotAllowed, operation.verb)
			if IsUnavailable(err) {
				t.Errorf("error = %v, want the gate to refuse before the socket is looked for", err)
			}
		})
	}
}

// TestRemovingTheInspectVerbDisablesEveryInspect pins the belt-and-braces half of
// the gate: the inspect that Logs and the lifecycle calls make before they act is
// itself gated, so taking ContainerInspect out of the verb set disables every
// inspect and not only the exported one. Like the test above it mutates package
// state and so must not run in parallel.
func TestRemovingTheInspectVerbDisablesEveryInspect(t *testing.T) {
	ctx := context.Background()
	client := testClient(t, absentSocketPath(t))

	removeVerb(t, VerbContainerInspect)
	for name, call := range map[string]func() error{
		"Logs":    func() error { _, err := client.Logs(ctx, "web-1", LogOptions{}); return err },
		"Start":   func() error { _, err := client.Start(ctx, "web-1"); return err },
		"Stop":    func() error { _, err := client.Stop(ctx, "web-1"); return err },
		"Restart": func() error { _, err := client.Restart(ctx, "web-1"); return err },
	} {
		t.Run(name, func(t *testing.T) {
			assertDockerError(t, call(), CodeVerbNotAllowed, VerbContainerInspect)
		})
	}
}

// ---------------------------------------------------------------------------
// The closure of the daemon surface, checked against the source
// ---------------------------------------------------------------------------

// daemonCallPattern matches the names allowlist.go enumerates: the SDK's
// container and image calls.
var daemonCallPattern = regexp.MustCompile(`^(?:Container|Image)[A-Z][A-Za-z]*$`)

// parseClientSource parses client.go as it ships, so the assertions below are
// about the file itself rather than about a list someone maintained by hand.
func parseClientSource(t *testing.T) *ast.File {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "client.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parsing client.go: %v", err)
	}
	return file
}

// daemonCalls is the closed set of daemon calls client.go may make, written out
// here rather than read from allowlist.go: the closure test has to fail when the
// set grows even if the verb table grew with it, so the expectation cannot come
// from the code under test.
var daemonCalls = []string{
	"ContainerInspect",
	"ContainerList",
	"ContainerLogs",
	"ContainerRestart",
	"ContainerStart",
	"ContainerStop",
	"ImagePull",
}

// TestClientFileMakesOnlyTheSevenDaemonCalls is the permanent form of the grep
// proof: the Container*/Image* calls in client.go must be exactly the seven the
// plan enumerates, each with one call site, and the verb table must name the same
// seven. An eighth call fails here.
func TestClientFileMakesOnlyTheSevenDaemonCalls(t *testing.T) {
	t.Parallel()

	allowed := make(map[string]struct{}, len(daemonCalls))
	for _, name := range daemonCalls {
		allowed[name] = struct{}{}
	}
	for _, verb := range Verbs() {
		if _, ok := allowed[string(verb)]; !ok {
			t.Errorf("allowlist.go lists the verb %q, which is not one of the seven daemon calls this test pins", verb)
		}
	}
	if got := len(Verbs()); got != len(daemonCalls) {
		t.Errorf("allowlist.go lists %d verbs, want the closed set of %d", got, len(daemonCalls))
	}

	found := make(map[string]int)
	ast.Inspect(parseClientSource(t), func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		name := selector.Sel.Name
		if !daemonCallPattern.MatchString(name) {
			return true
		}
		if _, ok := allowed[name]; !ok {
			t.Errorf("client.go calls %s, which is not one of the seven allowed daemon calls", name)
		}
		found[name]++
		return true
	})

	for _, name := range daemonCalls {
		switch found[name] {
		case 0:
			t.Errorf("client.go never calls %s, want one call site for every allowed call", name)
		case 1:
		default:
			t.Errorf("client.go calls %s %d times, want one call site per call", name, found[name])
		}
	}
	if len(found) != len(daemonCalls) {
		t.Errorf("client.go makes %d distinct daemon calls, want the closed set of %d", len(found), len(daemonCalls))
	}
}

// gatedMethods maps each of client.go's seven daemon-call methods to the verb
// constant its gate must consult. A method that stopped calling AllowedVerb would
// be a call site reachable after its verb had been taken out of allowlist.go's
// closed set.
var gatedMethods = map[string]string{
	"List":    "VerbContainerList",
	"Inspect": "VerbContainerInspect",
	"Logs":    "VerbContainerLogs",
	"Start":   "VerbContainerStart",
	"Stop":    "VerbContainerStop",
	"Restart": "VerbContainerRestart",
	"Pull":    "VerbImagePull",
}

// gateArgument names the verb constant an AllowedVerb call is given, which
// client.go writes as string(VerbContainerList) and the like.
func gateArgument(call *ast.CallExpr) string {
	if len(call.Args) != 1 {
		return ""
	}
	conversion, ok := call.Args[0].(*ast.CallExpr)
	if !ok || len(conversion.Args) != 1 {
		return ""
	}
	ident, ok := conversion.Args[0].(*ast.Ident)
	if !ok {
		return ""
	}
	return ident.Name
}

// TestEveryDaemonMethodConsultsTheVerbGate walks each of the seven methods in
// client.go and proves it calls AllowedVerb for its own verb, so the call site is
// reachable only while allowlist.go still lists it. Removing a verb there
// disables the call rather than leaving it reachable.
func TestEveryDaemonMethodConsultsTheVerbGate(t *testing.T) {
	t.Parallel()

	file := parseClientSource(t)
	found := make(map[string][]string)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Body == nil {
			continue
		}
		wantVerb, gated := gatedMethods[fn.Name.Name]
		if !gated {
			continue
		}
		var gates []string
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			ident, ok := call.Fun.(*ast.Ident)
			if !ok || ident.Name != "AllowedVerb" {
				return true
			}
			gates = append(gates, gateArgument(call))
			return true
		})
		if len(gates) == 0 {
			t.Errorf("Client.%s never calls AllowedVerb, want its verb gate in front of the daemon call", fn.Name.Name)
			continue
		}
		found[fn.Name.Name] = gates
		if !slices.Contains(gates, wantVerb) {
			t.Errorf("Client.%s gates on %v, want %s", fn.Name.Name, gates, wantVerb)
		}
	}
	for method := range gatedMethods {
		if _, ok := found[method]; !ok {
			t.Errorf("client.go has no gated Client.%s method, want all seven daemon calls", method)
		}
	}
}

// TestListAlwaysAsksForEveryContainer holds the plan 0.1.2 requirement in place:
// the list call must ask for stopped containers as well as running ones, and must
// carry the host's label filter, so no future change can quietly narrow the
// inventory a caller sees.
func TestListAlwaysAsksForEveryContainer(t *testing.T) {
	t.Parallel()

	var found bool
	ast.Inspect(parseClientSource(t), func(node ast.Node) bool {
		literal, ok := node.(*ast.CompositeLit)
		if !ok {
			return true
		}
		selector, ok := literal.Type.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "ContainerListOptions" {
			return true
		}
		found = true
		var all, filters bool
		for _, element := range literal.Elts {
			pair, ok := element.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, ok := pair.Key.(*ast.Ident)
			if !ok {
				continue
			}
			switch key.Name {
			case "All":
				all = true
				value, ok := pair.Value.(*ast.Ident)
				if !ok || value.Name != "true" {
					t.Errorf("ContainerListOptions.All is set to something other than true, want stopped containers listed")
				}
			case "Filters":
				filters = true
			}
		}
		if !all {
			t.Error("ContainerListOptions does not set All, want true so stopped containers are listed")
		}
		if !filters {
			t.Error("ContainerListOptions does not set Filters, want the host's label filter on the query")
		}
		return true
	})
	if !found {
		t.Fatal("client.go builds no ContainerListOptions, want the one list call")
	}
}

// forbiddenSelectors are the SDK members client.go must never reach for: the
// options that pin an API version or take one from the environment, and the
// daemon calls outside the closed set — including Ping, which would be an eighth
// call and is why unavailability is classified from the operation that was
// attempted instead.
var forbiddenSelectors = []string{
	"FromEnv", "WithAPIVersion", "WithAPIVersionFromEnv", "WithAPIVersionNegotiation",
	"Ping", "Info", "ServerVersion",
	"ContainerCreate", "ContainerRemove", "ContainerUpdate", "ContainerAttach",
	"ContainerCommit", "ContainerDiff", "ContainerExport", "ContainerKill",
	"ContainerPause", "ContainerPrune", "ContainerRename", "ContainerResize",
	"ContainerStats", "ContainerTop", "ContainerUnpause", "ContainerWait",
	"ContainerExec", "ExecCreate", "ExecStart", "ExecAttach", "ExecInspect",
	"ExecResize", "ImageInspect", "ImageList", "ImageBuild", "ImageLoad",
	"ImagePush", "ImageRemove", "ImageTag", "ImageHistory", "ImageSearch",
	"CopyFromContainer", "CopyToContainer", "DiskUsage", "Events",
}

// TestClientFileNeverPinsAnAPIVersionOrMakesAnotherCall keeps both halves of the
// closure permanent: no version pinning, and no daemon call outside the seven.
func TestClientFileNeverPinsAnAPIVersionOrMakesAnotherCall(t *testing.T) {
	t.Parallel()

	forbidden := make(map[string]struct{}, len(forbiddenSelectors))
	for _, name := range forbiddenSelectors {
		forbidden[name] = struct{}{}
	}
	ast.Inspect(parseClientSource(t), func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if _, banned := forbidden[selector.Sel.Name]; banned {
			t.Errorf("client.go reaches for %s, which the closed surface forbids", selector.Sel.Name)
		}
		return true
	})
}

// TestNewPassesOnlyTheHostOption proves nothing disabled API-version
// negotiation: the SDK client is built with WithHost and no other option, so the
// negotiation its documentation describes is what runs on the first request.
func TestNewPassesOnlyTheHostOption(t *testing.T) {
	t.Parallel()

	var found bool
	ast.Inspect(parseClientSource(t), func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		root, ok := selector.X.(*ast.Ident)
		if !ok || root.Name != "client" || selector.Sel.Name != "New" {
			return true
		}
		found = true
		if len(call.Args) != 1 {
			t.Fatalf("client.New is called with %d options, want only WithHost", len(call.Args))
		}
		option, ok := call.Args[0].(*ast.CallExpr)
		if !ok {
			t.Fatalf("client.New's option is %T, want a WithHost call", call.Args[0])
		}
		optionSelector, ok := option.Fun.(*ast.SelectorExpr)
		if !ok || optionSelector.Sel.Name != "WithHost" {
			t.Fatalf("client.New's option is %v, want WithHost", option.Fun)
		}
		return true
	})
	if !found {
		t.Fatal("client.go never calls client.New, want the one construction of the SDK client")
	}
}

// ---------------------------------------------------------------------------
// The typed error
// ---------------------------------------------------------------------------

// TestErrorFormatsVerbCodeAndCause pins the message shape the channel and the
// audit rows read: "docker: <Verb>: <Code>: <cause>", with the verb left out when
// there is none.
func TestErrorFormatsVerbCodeAndCause(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "verb, code and cause",
			err:  &Error{Code: CodeInvalidReference, Verb: VerbImagePull, Err: ErrInvalidReference},
			want: "docker: ImagePull: invalid_reference: docker: invalid image reference",
		},
		{
			name: "verb and code",
			err:  &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerList},
			want: "docker: ContainerList: verb_not_allowed",
		},
		{
			name: "code and cause",
			err:  &Error{Code: CodeDaemonError, Err: errors.New("boom")},
			want: "docker: daemon_error: boom",
		},
		{
			name: "code alone",
			err:  &Error{Code: CodeDaemonError},
			want: "docker: daemon_error",
		},
		{
			name: "nil receiver",
			want: "<nil>",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestErrorUnwrapAndIs covers the classification surface callers rely on:
// errors.Is walks to the cause, errors.Is against another *Error matches on the
// code alone, and the unavailable sentinel is answered from the code as well as
// from the cause.
func TestErrorUnwrapAndIs(t *testing.T) {
	t.Parallel()

	cause := fmt.Errorf("dial unix /var/run/docker.sock: %w", syscall.ENOENT)
	err := &Error{Code: CodeRuntimeUnavailable, Verb: VerbContainerList, Err: cause}

	if !errors.Is(err, syscall.ENOENT) {
		t.Errorf("errors.Is(%v, ENOENT) = false, want the cause reachable through Unwrap", err)
	}
	if got, want := err.Unwrap(), cause; got != want {
		t.Errorf("Unwrap() = %v, want the cause %v", got, want)
	}
	if !errors.Is(err, ErrRuntimeUnavailable) || !IsUnavailable(err) {
		t.Errorf("errors.Is(%v, ErrRuntimeUnavailable) = false, want true", err)
	}
	if !errors.Is(err, &Error{Code: CodeRuntimeUnavailable}) {
		t.Error("errors.Is against another *Error with the same code = false, want true")
	}
	if errors.Is(err, &Error{Code: CodeDaemonError}) {
		t.Error("errors.Is against another *Error with a different code = true, want false")
	}

	// An Error carrying the code answers the sentinel even when nothing in its
	// cause wraps it.
	if bare := (&Error{Code: CodeRuntimeUnavailable}); !errors.Is(bare, ErrRuntimeUnavailable) {
		t.Error("errors.Is(bare, ErrRuntimeUnavailable) = false, want the code to answer the sentinel")
	}

	var nilErr *Error
	if nilErr.Unwrap() != nil {
		t.Error("(*Error)(nil).Unwrap() != nil, want nil")
	}
	if nilErr.Is(ErrRuntimeUnavailable) {
		t.Error("(*Error)(nil).Is(...) = true, want false")
	}
	if IsUnavailable(nil) {
		t.Error("IsUnavailable(nil) = true, want false")
	}
}

// TestClassifyErrorSeparatesUnavailabilityFromRefusals is the plan 0.3.3 rule in
// table form: a daemon that cannot be reached is unavailable, a daemon that said
// no is a daemon error, and a caller's own cancelled context is neither a
// missing daemon nor a retry.
func TestClassifyErrorSeparatesUnavailabilityFromRefusals(t *testing.T) {
	t.Parallel()

	transport := &url.Error{Op: "Post", URL: "http://docker/v1.57/containers/json"}
	cases := []struct {
		name string
		err  error
		want Code
	}{
		{
			name: "absent socket",
			err:  &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ENOENT}},
			want: CodeRuntimeUnavailable,
		},
		{name: "refused connection", err: syscall.ECONNREFUSED, want: CodeRuntimeUnavailable},
		{name: "wrapped reset", err: fmt.Errorf("read: %w", syscall.ECONNRESET), want: CodeRuntimeUnavailable},
		{
			name: "permission denied",
			err:  &os.PathError{Op: "dial", Path: "/var/run/docker.sock", Err: syscall.EACCES},
			want: CodeRuntimeUnavailable,
		},
		{name: "closed connection", err: net.ErrClosed, want: CodeRuntimeUnavailable},
		{name: "missing file", err: os.ErrNotExist, want: CodeRuntimeUnavailable},
		{
			name: "an error already marked unavailable",
			err:  fmt.Errorf("%w: the socket went away", ErrRuntimeUnavailable),
			want: CodeRuntimeUnavailable,
		},
		{
			// A network operation failure whose cause names no sentinel of its
			// own is still a daemon that could not be reached.
			name: "a network operation failure",
			err:  &net.OpError{Op: "dial", Net: "unix", Err: errors.New("the connection was torn down")},
			want: CodeRuntimeUnavailable,
		},
		{
			name: "transport failure",
			err:  &url.Error{Op: transport.Op, URL: transport.URL, Err: errors.New("broken pipe")},
			want: CodeRuntimeUnavailable,
		},
		{
			name: "cancelled context",
			err:  &url.Error{Op: transport.Op, URL: transport.URL, Err: context.Canceled},
			want: CodeDaemonError,
		},
		{
			name: "expired deadline",
			err:  &url.Error{Op: transport.Op, URL: transport.URL, Err: context.DeadlineExceeded},
			want: CodeDaemonError,
		},
		{
			name: "daemon refusal",
			err:  errors.New("Error response from daemon: container is not running"),
			want: CodeDaemonError,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			classified := classifyError(VerbContainerList, tc.err)
			if classified.Code != tc.want {
				t.Fatalf("classifyError(%v).Code = %q, want %q", tc.err, classified.Code, tc.want)
			}
			if classified.Verb != VerbContainerList {
				t.Errorf("verb = %q, want %q", classified.Verb, VerbContainerList)
			}
			if got, want := IsUnavailable(classified), tc.want == CodeRuntimeUnavailable; got != want {
				t.Errorf("IsUnavailable(%v) = %t, want %t", classified, got, want)
			}
			if classified.Unwrap() == nil {
				t.Error("classifyError dropped the cause, want it kept for errors.Is")
			}
		})
	}

	if got := classifyError(VerbContainerList, nil); got != nil {
		t.Errorf("classifyError(nil) = %v, want nil", got)
	}

	// An error this package already built is passed through, not wrapped twice.
	built := &Error{Code: CodeInvalidReference, Verb: VerbImagePull, Err: ErrInvalidReference}
	if got := classifyError(VerbContainerList, built); got != built {
		t.Errorf("classifyError over a built error = %v, want the same error back", got)
	}
}

// ---------------------------------------------------------------------------
// Translating daemon payloads into this package's types
// ---------------------------------------------------------------------------

// TestContainerFromSummary covers every field a list item carries: the name
// without its slash, the digest the daemon resolved, the compose project, the
// sorted ports and the copy of the labels.
func TestContainerFromSummary(t *testing.T) {
	t.Parallel()

	manifestDigest := "sha256:" + strings.Repeat("a", 64)
	imageID := "sha256:" + strings.Repeat("b", 64)
	labels := map[string]string{composeProjectLabel: "fleetview", "fleetview.host": "sim-a"}
	item := container.Summary{
		ID:                      strings.Repeat("c", 64),
		Names:                   []string{"/web-1", "/alias"},
		Image:                   "nginx:1.27",
		ImageID:                 imageID,
		ImageManifestDescriptor: &ocispec.Descriptor{Digest: digest.Digest(manifestDigest)},
		Created:                 1777712730,
		State:                   container.StateRunning,
		Status:                  "Up 3 hours",
		Labels:                  labels,
		Ports: []container.PortSummary{
			{PrivatePort: 443, PublicPort: 8443, Type: "tcp", IP: netip.MustParseAddr("127.0.0.1")},
			{PrivatePort: 80, Type: "tcp"},
		},
	}

	got := containerFromSummary(item)
	want := Container{
		ID:             item.ID,
		Name:           "web-1",
		Image:          "nginx:1.27",
		ImageDigest:    manifestDigest,
		State:          "running",
		Status:         "Up 3 hours",
		ComposeProject: "fleetview",
		Ports: []Port{
			{Private: 80, Type: "tcp"},
			{Private: 443, Public: 8443, Type: "tcp", IP: "127.0.0.1"},
		},
		Labels:  map[string]string{composeProjectLabel: "fleetview", "fleetview.host": "sim-a"},
		Created: time.Unix(1777712730, 0).UTC(),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("containerFromSummary() =\n%+v\nwant\n%+v", got, want)
	}

	// The labels belong to this package once the response is translated: the
	// SDK's map is the response's, and the report that carries them is built
	// later.
	labels["fleetview.host"] = "mutated"
	if got.Labels["fleetview.host"] != "sim-a" {
		t.Errorf("Labels = %v, want a copy the response map cannot change", got.Labels)
	}
}

// TestContainerFromSummaryWithoutDigestOrName covers the fields the daemon may
// leave out: an image id stands in for a digest, the short id stands in for a
// missing name, and nothing is invented for a missing creation time.
func TestContainerFromSummaryWithoutDigestOrName(t *testing.T) {
	t.Parallel()

	item := container.Summary{
		ID:      strings.Repeat("d", 64),
		Names:   []string{"", "/"},
		Image:   "redis:8",
		ImageID: "sha256:" + strings.Repeat("e", 64),
	}
	got := containerFromSummary(item)
	if got.ImageDigest != item.ImageID {
		t.Errorf("ImageDigest = %q, want the image id %q when no manifest digest came", got.ImageDigest, item.ImageID)
	}
	if got.Name != shortID(item.ID) {
		t.Errorf("Name = %q, want the short id %q when the daemon reported no name", got.Name, shortID(item.ID))
	}
	if !got.Created.IsZero() {
		t.Errorf("Created = %v, want the zero time when the daemon reported none", got.Created)
	}
	// A container with no labels or ports carries empty collections, never nil:
	// they are serialised to the control plane, where a nil map or slice is
	// written as null and ContainerInfo refuses it.
	if got.Labels == nil || len(got.Labels) != 0 {
		t.Errorf("Labels = %#v, want an empty non-nil map for a container with no labels", got.Labels)
	}
	if got.Ports == nil || len(got.Ports) != 0 {
		t.Errorf("Ports = %+v, want an empty non-nil slice for a container with no ports", got.Ports)
	}
}

// TestImageDigestNeverInventsAValue covers the rule that an absent digest stays
// absent: the manifest descriptor wins, the image id stands in when there is no
// descriptor, and anything that is not a sha256 digest leaves the field empty
// rather than being fetched with a call the verb set refuses.
func TestImageDigestNeverInventsAValue(t *testing.T) {
	t.Parallel()

	valid := "sha256:" + strings.Repeat("f", 64)
	other := "sha256:" + strings.Repeat("1", 64)
	cases := []struct {
		name     string
		manifest string
		imageID  string
		want     string
	}{
		{name: "manifest wins", manifest: valid, imageID: other, want: valid},
		{name: "image id stands in", imageID: valid, want: valid},
		{name: "malformed manifest falls back", manifest: "sha256:abc", imageID: valid, want: valid},
		{name: "neither is a digest", imageID: "redis:8", want: ""},
		{name: "nothing at all", want: ""},
		{name: "upper case hex is not a digest", manifest: strings.ToUpper(valid), want: ""},
	}
	for _, tc := range cases {
		if got := imageDigest(tc.manifest, tc.imageID); got != tc.want {
			t.Errorf("%s: imageDigest(%q, %q) = %q, want %q", tc.name, tc.manifest, tc.imageID, got, tc.want)
		}
	}
}

// TestInspectFromResponse covers the detail an inspect answers: the process, the
// exit code, the healthcheck, the two timestamps, the TTY flag the log stream
// depends on, and the port bindings.
func TestInspectFromResponse(t *testing.T) {
	t.Parallel()

	imageID := "sha256:" + strings.Repeat("a", 64)
	manifestDigest := "sha256:" + strings.Repeat("f", 64)
	response := container.InspectResponse{
		ID:                      strings.Repeat("b", 64),
		Name:                    "/api",
		Image:                   imageID,
		ImageManifestDescriptor: &ocispec.Descriptor{Digest: digest.Digest(manifestDigest)},
		RestartCount:            2,
		Created:                 "2026-05-04T10:15:30.123456789Z",
		State: &container.State{
			Status:     container.StateRunning,
			Pid:        4242,
			ExitCode:   0,
			StartedAt:  "2026-05-04T10:16:00Z",
			FinishedAt: "0001-01-01T00:00:00Z",
			Health:     &container.Health{Status: container.Healthy},
		},
		Config: &container.Config{
			Image:  "fleetview/demo:latest",
			Tty:    true,
			Labels: map[string]string{composeProjectLabel: "demo"},
		},
		NetworkSettings: &container.NetworkSettings{Ports: network.PortMap{
			network.MustParsePort("9000/tcp"): nil,
			network.MustParsePort("80/tcp"): {{
				HostIP:   netip.MustParseAddr("0.0.0.0"),
				HostPort: "8080",
			}},
		}},
	}

	got := inspectFromResponse(response)
	if !got.tty {
		t.Error("tty = false, want true from Config.Tty")
	}
	detail := got.detail
	if detail.ID != response.ID || detail.Name != "api" {
		t.Errorf("identity = %q/%q, want %q/%q", detail.ID, detail.Name, response.ID, "api")
	}
	if detail.Image != "fleetview/demo:latest" {
		t.Errorf("Image = %q, want the reference Config carries", detail.Image)
	}
	if detail.ImageDigest != manifestDigest {
		t.Errorf("ImageDigest = %q, want the manifest digest %q", detail.ImageDigest, manifestDigest)
	}
	if detail.ComposeProject != "demo" {
		t.Errorf("ComposeProject = %q, want %q", detail.ComposeProject, "demo")
	}
	if detail.State != "running" {
		t.Errorf("State = %q, want %q", detail.State, "running")
	}
	if detail.PID != 4242 || detail.ExitCode != 0 || detail.RestartCount != 2 {
		t.Errorf("PID/ExitCode/RestartCount = %d/%d/%d, want 4242/0/2", detail.PID, detail.ExitCode, detail.RestartCount)
	}
	if detail.Health != "healthy" {
		t.Errorf("Health = %q, want %q", detail.Health, "healthy")
	}
	if want := time.Date(2026, 5, 4, 10, 16, 0, 0, time.UTC); !detail.StartedAt.Equal(want) {
		t.Errorf("StartedAt = %v, want %v", detail.StartedAt, want)
	}
	if !detail.FinishedAt.IsZero() {
		t.Errorf("FinishedAt = %v, want the zero time for a container that never finished", detail.FinishedAt)
	}
	wantPorts := []Port{
		{Private: 80, Public: 8080, Type: "tcp", IP: "0.0.0.0"},
		{Private: 9000, Type: "tcp"},
	}
	if !reflect.DeepEqual(detail.Ports, wantPorts) {
		t.Errorf("Ports = %+v, want %+v", detail.Ports, wantPorts)
	}
}

// TestInspectFromResponseWithNoConfigOrState covers a response that carries
// neither: nothing is invented, the image falls back to the response's own
// field, and the name to the short id.
func TestInspectFromResponseWithNoConfigOrState(t *testing.T) {
	t.Parallel()

	got := inspectFromResponse(container.InspectResponse{ID: "abcdef1234567890", Image: "redis:8"})
	if got.tty {
		t.Error("tty = true, want false when the response carries no config")
	}
	if got.detail.Image != "redis:8" {
		t.Errorf("Image = %q, want the response's own image field", got.detail.Image)
	}
	if got.detail.Name != "abcdef123456" {
		t.Errorf("Name = %q, want the short id when no name came", got.detail.Name)
	}
	if got.detail.Labels == nil || len(got.detail.Labels) != 0 {
		t.Errorf("Labels = %#v, want an empty non-nil map", got.detail.Labels)
	}
	if got.detail.State != "" || got.detail.PID != 0 || got.detail.Health != "" || got.detail.ExitCode != 0 {
		t.Errorf("state = %q/%d/%q/%d, want the zero values for a response with no state",
			got.detail.State, got.detail.PID, got.detail.Health, got.detail.ExitCode)
	}
	if got.detail.Ports == nil || len(got.detail.Ports) != 0 {
		t.Errorf("Ports = %+v, want an empty non-nil slice for a response with no network settings",
			got.detail.Ports)
	}
}

// TestInspectPortsSkipsAnInvalidPortAndAnUnparsableHostPort covers the two
// degenerate bindings an inspect can carry: the zero port, and a binding whose
// host port is not a number.
func TestInspectPortsSkipsAnInvalidPortAndAnUnparsableHostPort(t *testing.T) {
	t.Parallel()

	got := inspectPorts(&container.NetworkSettings{Ports: network.PortMap{
		{}: nil,
		network.MustParsePort("80/tcp"): {{
			HostPort: "",
		}},
	}})
	want := []Port{{Private: 80, Type: "tcp"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("inspectPorts() = %+v, want %+v", got, want)
	}
	if got := inspectPorts(nil); got == nil || len(got) != 0 {
		t.Errorf("inspectPorts(nil) = %+v, want an empty non-nil slice so JSON carries []", got)
	}
}

// TestContainerNameFallsBackToTheShortID covers the name rules: the leading
// slash goes, an empty name falls through to the next one, and a container with
// no name at all is shown by its short id.
func TestContainerNameFallsBackToTheShortID(t *testing.T) {
	t.Parallel()

	longID := strings.Repeat("0123456789ab", 5)
	cases := []struct {
		names []string
		id    string
		want  string
	}{
		{names: []string{"/web-1", "/alias"}, id: longID, want: "web-1"},
		{names: []string{"", "/real"}, id: longID, want: "real"},
		{names: nil, id: longID, want: longID[:12]},
		{names: []string{"", "/"}, id: "short", want: "short"},
		{names: nil, id: "short", want: "short"},
	}
	for _, tc := range cases {
		if got := containerName(tc.names, tc.id); got != tc.want {
			t.Errorf("containerName(%v, %q) = %q, want %q", tc.names, tc.id, got, tc.want)
		}
	}
}

// TestParseDaemonTime covers the timestamps the daemon writes as strings: an RFC
// 3339 value in any offset becomes UTC, and anything else becomes the zero time
// instead of failing a report.
func TestParseDaemonTime(t *testing.T) {
	t.Parallel()

	want := time.Date(2026, 5, 4, 10, 15, 30, 123456789, time.UTC)
	cases := map[string]time.Time{
		"2026-05-04T10:15:30.123456789Z":      want,
		"  2026-05-04T10:15:30.123456789Z  ":  want,
		"2026-05-04T12:15:30.123456789+02:00": want,
		"":                                    {},
		"0001-01-01T00:00:00Z":                {},
		"not a timestamp":                     {},
		"2026-05-04":                          {},
	}
	for value, expected := range cases {
		if got := parseDaemonTime(value); !got.Equal(expected) {
			t.Errorf("parseDaemonTime(%q) = %v, want %v", value, got, expected)
		}
	}
}

// ---------------------------------------------------------------------------
// Container logs: framing, lines and the stream
// ---------------------------------------------------------------------------

// logFrame builds one multiplexed log frame: the 8-byte header plan 0.3.3
// describes, followed by its payload.
func logFrame(streamType byte, payload string) []byte {
	frame := make([]byte, frameHeaderSize+len(payload))
	frame[0] = streamType
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	copy(frame[frameHeaderSize:], payload)
	return frame
}

// drainLogDemuxer feeds data to a demuxer in fixed-size chunks and returns every
// line it produced, including what the final flush emits.
func drainLogDemuxer(t *testing.T, demux *logDemuxer, data []byte, chunkSize int) ([]LogLine, error) {
	t.Helper()
	var lines []LogLine
	for offset := 0; offset < len(data); offset += chunkSize {
		end := min(offset+chunkSize, len(data))
		got, err := demux.feed(data[offset:end])
		lines = append(lines, got...)
		if err != nil {
			return lines, err
		}
	}
	tail, err := demux.flush()
	lines = append(lines, tail...)
	return lines, err
}

// assertLogLines compares decoded lines field by field. Times are compared with
// Equal rather than by identity, because two ways of building the same instant
// are the same timestamp.
func assertLogLines(t *testing.T, got, want []LogLine) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d lines %+v, want %d %+v", len(got), got, len(want), want)
	}
	for index := range want {
		if got[index].Stream != want[index].Stream || got[index].Text != want[index].Text || !got[index].At.Equal(want[index].At) {
			t.Errorf("line %d = %+v, want %+v", index, got[index], want[index])
		}
	}
}

// TestLogDemuxerRebuildsWholeLinesAcrossFrames is the core of the demultiplexer:
// a line the daemon split across two frames is one line, a stderr line is not
// merged into a stdout one, and a trailing fragment is emitted at the end of the
// stream.
func TestLogDemuxerRebuildsWholeLinesAcrossFrames(t *testing.T) {
	t.Parallel()

	data := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "hello "),
		logFrame(frameStreamStdout, "world\nsecond line\npar"),
		logFrame(frameStreamStderr, "boom\n"),
		logFrame(frameStreamStdout, "tial"),
		logFrame(frameStreamStderr, "error tail"),
	}, nil)

	lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, len(data))
	if err != nil {
		t.Fatalf("demultiplexing: %v", err)
	}
	assertLogLines(t, lines, []LogLine{
		{Stream: StreamStdout, Text: "hello world"},
		{Stream: StreamStdout, Text: "second line"},
		{Stream: StreamStderr, Text: "boom"},
		{Stream: StreamStdout, Text: "partial"},
		{Stream: StreamStderr, Text: "error tail"},
	})
}

// TestLogDemuxerCarriesOneLineAcrossThreeFrames is the carry buffer at its
// longest: a line the daemon delivered as three separate frames comes out once,
// whole, and the line after it is not merged into it.
func TestLogDemuxerCarriesOneLineAcrossThreeFrames(t *testing.T) {
	t.Parallel()

	data := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "part one "),
		logFrame(frameStreamStdout, "part two "),
		logFrame(frameStreamStdout, "part three\n"),
		logFrame(frameStreamStdout, "next\n"),
	}, nil)

	lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, len(data))
	if err != nil {
		t.Fatalf("demultiplexing: %v", err)
	}
	assertLogLines(t, lines, []LogLine{
		{Stream: StreamStdout, Text: "part one part two part three"},
		{Stream: StreamStdout, Text: "next"},
	})
}

// TestLogDemuxerIgnoresAnEmptyChunk covers the read that returned nothing: an
// empty chunk completes no frame, emits no line and leaves a half-read header
// where it was, so the next chunk still finishes it.
func TestLogDemuxerIgnoresAnEmptyChunk(t *testing.T) {
	t.Parallel()

	demux := newLogDemuxer(false, false)
	frame := logFrame(frameStreamStdout, "hello\n")
	if lines, err := demux.feed(frame[:4]); lines != nil || err != nil {
		t.Fatalf("feed of half a header = (%v, %v), want nothing yet", lines, err)
	}
	if lines, err := demux.feed(nil); lines != nil || err != nil {
		t.Fatalf("feed of an empty chunk = (%v, %v), want nothing", lines, err)
	}
	lines, err := demux.feed(frame[4:])
	if err != nil {
		t.Fatalf("feed of the rest of the frame: %v", err)
	}
	assertLogLines(t, lines, []LogLine{{Stream: StreamStdout, Text: "hello"}})
}

// TestLogDemuxerIgnoresReadBoundaries proves the framing is rebuilt from the byte
// stream rather than guessed from chunk edges: the same bytes delivered in any
// chunk size produce the same lines, in the same order, with nothing duplicated.
func TestLogDemuxerIgnoresReadBoundaries(t *testing.T) {
	t.Parallel()

	data := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "line one\nline tw"),
		logFrame(frameStreamStderr, "o\nsta"),
		logFrame(frameStreamStderr, "ck trace\n"),
		logFrame(frameStreamStdout, "o\nline three\n"),
		logFrame(frameStreamStderr, ""),
		logFrame(frameStreamStdout, "unterminated"),
	}, nil)
	want := []LogLine{
		{Stream: StreamStdout, Text: "line one"},
		{Stream: StreamStderr, Text: "o"},
		{Stream: StreamStderr, Text: "stack trace"},
		{Stream: StreamStdout, Text: "line two"},
		{Stream: StreamStdout, Text: "line three"},
		{Stream: StreamStdout, Text: "unterminated"},
	}

	for _, chunkSize := range []int{1, 2, 3, 5, 7, 11, len(data)} {
		lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, chunkSize)
		if err != nil {
			t.Fatalf("chunk size %d: %v", chunkSize, err)
		}
		if !reflect.DeepEqual(lines, want) {
			t.Errorf("chunk size %d:\n%+v\nwant\n%+v", chunkSize, lines, want)
		}
	}
}

// TestLogDemuxerPassesATTIStreamThroughAsStdout covers the TTY case: no headers,
// one stream, and bytes that happen to look like a header stay text.
func TestLogDemuxerPassesATTIStreamThroughAsStdout(t *testing.T) {
	t.Parallel()

	data := append([]byte("first\nsec"), append([]byte{frameStreamStdout, 0, 0, 0, 0, 0, 0, 5}, []byte("ond\nlast")...)...)
	lines, err := drainLogDemuxer(t, newLogDemuxer(true, false), data, 4)
	if err != nil {
		t.Fatalf("demultiplexing a TTY stream: %v", err)
	}
	assertLogLines(t, lines, []LogLine{
		{Stream: StreamStdout, Text: "first"},
		{Stream: StreamStdout, Text: "sec\x01\x00\x00\x00\x00\x00\x00\x05ond"},
		{Stream: StreamStdout, Text: "last"},
	})
}

// TestLogStreamPassesATTIStreamThrough proves the TTY branch holds for the whole
// stream and not only for the demultiplexer: a TTY container's output carries no
// frame headers, so its bytes arrive as stdout lines with nothing stripped and
// the trailing fragment is emitted at the end.
func TestLogStreamPassesATTIStreamThrough(t *testing.T) {
	t.Parallel()

	stream := newLogStream(io.NopCloser(strings.NewReader("first\nsecond\nthird")), true, false)
	defer func() { _ = stream.Close() }()

	var got []LogLine
	for {
		line, err := stream.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, line)
	}
	assertLogLines(t, got, []LogLine{
		{Stream: StreamStdout, Text: "first"},
		{Stream: StreamStdout, Text: "second"},
		{Stream: StreamStdout, Text: "third"},
	})
}

// TestLogDemuxerSplitsALinePastTheCeiling covers the memory bound: a container
// printing past maxLogLineBytes without a newline is emitted in ceiling-sized
// pieces rather than buffered without bound.
func TestLogDemuxerSplitsALinePastTheCeiling(t *testing.T) {
	t.Parallel()

	payload := strings.Repeat("a", maxLogLineBytes+10)
	lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), logFrame(frameStreamStdout, payload), 4096)
	if err != nil {
		t.Fatalf("demultiplexing a long line: %v", err)
	}
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want the line split at the ceiling", len(lines))
	}
	if len(lines[0].Text) != maxLogLineBytes {
		t.Errorf("first piece is %d bytes, want %d", len(lines[0].Text), maxLogLineBytes)
	}
	if len(lines[1].Text) != 10 {
		t.Errorf("second piece is %d bytes, want the remaining 10", len(lines[1].Text))
	}
}

// TestLogDemuxerRefusesCorruptFraming covers the three ways a frame header can be
// untrustworthy. Each names the defect, and the line decoded before the
// corruption still comes back: nothing the daemon sent is lost behind an error.
func TestLogDemuxerRefusesCorruptFraming(t *testing.T) {
	t.Parallel()

	oversized := make([]byte, frameHeaderSize)
	oversized[0] = frameStreamStdout
	binary.BigEndian.PutUint32(oversized[4:8], uint32(maxLogFrameBytes)+1)

	cases := map[string]struct {
		header []byte
		want   string
	}{
		"stream type outside the two": {
			header: []byte{3, 0, 0, 0, 0, 0, 0, 1},
			want:   "stream type 3",
		},
		"zero stream type": {
			header: []byte{0, 0, 0, 0, 0, 0, 0, 1},
			want:   "stream type 0",
		},
		"reserved byte set": {
			header: []byte{frameStreamStdout, 0, 1, 0, 0, 0, 0, 1},
			want:   "reserved",
		},
		"length past the ceiling": {
			header: oversized,
			want:   "exceeds",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			data := append(logFrame(frameStreamStdout, "good\n"), tc.header...)
			lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, len(data))
			assertLogLines(t, lines, []LogLine{{Stream: StreamStdout, Text: "good"}})
			dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerLogs)
			if !strings.Contains(dockerErr.Error(), tc.want) {
				t.Errorf("error = %q, want it to name %q", dockerErr, tc.want)
			}
		})
	}
}

// TestLogDemuxerReportsATruncatedStream covers the two ways a stream can stop
// mid-frame. A partial payload is reported as a line and the truncation as an
// error; a partial header has nothing to report as a line.
func TestLogDemuxerReportsATruncatedStream(t *testing.T) {
	t.Parallel()

	header := make([]byte, frameHeaderSize)
	header[0] = frameStreamStdout
	binary.BigEndian.PutUint32(header[4:8], 5)

	t.Run("payload short of its frame", func(t *testing.T) {
		t.Parallel()

		data := append(append([]byte{}, header...), []byte("abc")...)
		lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, len(data))
		assertLogLines(t, lines, []LogLine{{Stream: StreamStdout, Text: "abc"}})
		dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerLogs)
		if !strings.Contains(dockerErr.Error(), "short of a frame") {
			t.Errorf("error = %q, want it to say the stream ended short of a frame", dockerErr)
		}
	})

	t.Run("inside a header", func(t *testing.T) {
		t.Parallel()

		lines, err := drainLogDemuxer(t, newLogDemuxer(false, false), header[:4], 4)
		if len(lines) != 0 {
			t.Errorf("lines = %+v, want none from an incomplete header", lines)
		}
		dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerLogs)
		if !strings.Contains(dockerErr.Error(), "inside a frame header") {
			t.Errorf("error = %q, want it to say the stream ended inside a header", dockerErr)
		}
	})
}

// TestLogDemuxerReadsDaemonTimestamps covers both settings: with timestamps
// requested the daemon's RFC 3339 prefix becomes the line's time and leaves the
// text, and without it the prefix is part of the text and no time is claimed.
func TestLogDemuxerReadsDaemonTimestamps(t *testing.T) {
	t.Parallel()

	data := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "2026-05-04T10:15:30.123456789Z hello\r\n"),
		logFrame(frameStreamStdout, "plain line\n"),
		logFrame(frameStreamStderr, "2026-05-04T10:15:31Z \n"),
		logFrame(frameStreamStdout, "not a timestamp here\n"),
		logFrame(frameStreamStdout, "no-space-at-all\n"),
	}, nil)

	withTimestamps, err := drainLogDemuxer(t, newLogDemuxer(false, true), data, len(data))
	if err != nil {
		t.Fatalf("demultiplexing with timestamps: %v", err)
	}
	assertLogLines(t, withTimestamps, []LogLine{
		{
			Stream: StreamStdout,
			At:     time.Date(2026, 5, 4, 10, 15, 30, 123456789, time.UTC),
			Text:   "hello",
		},
		{Stream: StreamStdout, Text: "plain line"},
		{
			Stream: StreamStderr,
			At:     time.Date(2026, 5, 4, 10, 15, 31, 0, time.UTC),
			Text:   "",
		},
		// A line whose first word is not a timestamp keeps its text whole, so a
		// container printing dates of its own is not misread as the daemon's.
		{Stream: StreamStdout, Text: "not a timestamp here"},
		{Stream: StreamStdout, Text: "no-space-at-all"},
	})

	plain, err := drainLogDemuxer(t, newLogDemuxer(false, false), data, len(data))
	if err != nil {
		t.Fatalf("demultiplexing without timestamps: %v", err)
	}
	if plain[0].Text != "2026-05-04T10:15:30.123456789Z hello" {
		t.Errorf("Text = %q, want the prefix left in the text when timestamps were not asked for", plain[0].Text)
	}
	if !plain[0].At.IsZero() {
		t.Errorf("At = %v, want the zero time when timestamps were not asked for", plain[0].At)
	}
}

// TestLogStreamDeliversLinesThenEOF runs the reader goroutine through its whole
// life: every line is delivered, the stream ends with io.EOF, and it keeps
// answering io.EOF afterwards.
func TestLogStreamDeliversLinesThenEOF(t *testing.T) {
	t.Parallel()

	data := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "one\ntw"),
		logFrame(frameStreamStdout, "o\n"),
		logFrame(frameStreamStderr, "error line\n"),
	}, nil)
	stream := newLogStream(io.NopCloser(bytes.NewReader(data)), false, false)

	var got []LogLine
	for {
		line, err := stream.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, line)
	}
	assertLogLines(t, got, []LogLine{
		{Stream: StreamStdout, Text: "one"},
		{Stream: StreamStdout, Text: "two"},
		{Stream: StreamStderr, Text: "error line"},
	})
	if _, err := stream.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Errorf("Next after the end = %v, want io.EOF again", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("Close = %v, want nil", err)
	}
}

// TestLogStreamNextHonoursItsContext covers the reason the reader runs on its own
// goroutine: a context that is done returns at once instead of waiting for a
// daemon that has not spoken, and the stream stays usable afterwards.
func TestLogStreamNextHonoursItsContext(t *testing.T) {
	t.Parallel()

	reader, writer := io.Pipe()
	stream := newLogStream(reader, false, false)
	defer func() {
		_ = writer.Close()
		_ = stream.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := stream.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Next with a short deadline = %v, want the context's error", err)
	}

	go func() { _, _ = writer.Write(logFrame(frameStreamStdout, "late\n")) }()
	line, err := stream.Next(context.Background())
	if err != nil {
		t.Fatalf("Next after the deadline passed: %v", err)
	}
	if line.Text != "late" {
		t.Errorf("line = %+v, want the line that arrived after the deadline", line)
	}
}

// TestLogStreamCloseStopsTheReader covers Close's contract: it unblocks a read
// the daemon never answered, waits for the reader to exit, ends Next with io.EOF,
// and is safe to call again.
func TestLogStreamCloseStopsTheReader(t *testing.T) {
	t.Parallel()

	reader, writer := io.Pipe()
	stream := newLogStream(reader, false, false)
	defer func() { _ = writer.Close() }()

	closed := make(chan error, 1)
	go func() { closed <- stream.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked while the daemon had not answered")
	}

	if _, err := stream.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Errorf("Next after Close = %v, want io.EOF", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("second Close = %v, want the first close's result", err)
	}
}

// closeErrorBody is a response body whose Close fails, to prove the error is
// reported rather than swallowed.
type closeErrorBody struct {
	err error
}

func (b closeErrorBody) Read([]byte) (int, error) { return 0, io.EOF }

func (b closeErrorBody) Close() error { return b.err }

// TestLogStreamCloseReportsTheBodysError covers the one error Close itself can
// report, and that a second Close reports the same one rather than closing twice.
func TestLogStreamCloseReportsTheBodysError(t *testing.T) {
	t.Parallel()

	body := closeErrorBody{err: errors.New("closing the connection: broken pipe")}
	stream := newLogStream(body, false, false)
	if _, err := stream.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("Next = %v, want io.EOF from an empty body", err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		if err := stream.Close(); !errors.Is(err, body.err) {
			t.Errorf("Close attempt %d = %v, want the body's error", attempt, err)
		}
	}
}

// failingBody is a response body whose read fails, which is what a daemon that
// dies mid-stream looks like.
type failingBody struct {
	err error
}

func (b failingBody) Read([]byte) (int, error) { return 0, b.err }

func (b failingBody) Close() error { return nil }

// TestLogStreamSurfacesAReadError covers the classification of a read that ended
// the stream: a reset connection is unavailability, a daemon that hung up is a
// daemon error.
func TestLogStreamSurfacesAReadError(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want Code
	}{
		{name: "connection reset", err: syscall.ECONNRESET, want: CodeRuntimeUnavailable},
		{name: "daemon hung up", err: errors.New("the daemon closed the stream"), want: CodeDaemonError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stream := newLogStream(failingBody{err: tc.err}, false, false)
			defer func() { _ = stream.Close() }()

			_, err := stream.Next(context.Background())
			assertDockerError(t, err, tc.want, VerbContainerLogs)
		})
	}
}

// partialBody delivers its bytes and then fails, which is a daemon dropping the
// stream part way through.
type partialBody struct {
	data []byte
	err  error
}

func (b *partialBody) Read(p []byte) (int, error) {
	if len(b.data) == 0 {
		return 0, b.err
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	return n, nil
}

func (b *partialBody) Close() error { return nil }

// TestLogStreamDeliversLinesBeforeAFailure pins the ordering: what the daemon
// sent before it dropped the stream is delivered first, and the error follows
// once nothing is left to read.
func TestLogStreamDeliversLinesBeforeAFailure(t *testing.T) {
	t.Parallel()

	body := &partialBody{
		data: logFrame(frameStreamStdout, "first\nsecond\n"),
		err:  errors.New("stream dropped"),
	}
	stream := newLogStream(body, false, false)
	defer func() { _ = stream.Close() }()

	var got []LogLine
	for {
		line, err := stream.Next(context.Background())
		if err != nil {
			assertDockerError(t, err, CodeDaemonError, VerbContainerLogs)
			break
		}
		got = append(got, line)
	}
	assertLogLines(t, got, []LogLine{
		{Stream: StreamStdout, Text: "first"},
		{Stream: StreamStdout, Text: "second"},
	})
}

// ---------------------------------------------------------------------------
// The pull progress stream
// ---------------------------------------------------------------------------

// TestDecodePullStreamDerivesTheDigest covers where the digest may come from and
// in what order: the last aux digest, then the last aux id, then a "Digest:"
// status line, and nothing invented when the daemon reported none.
func TestDecodePullStreamDerivesTheDigest(t *testing.T) {
	t.Parallel()

	digestA := "sha256:" + strings.Repeat("a", 64)
	digestB := "sha256:" + strings.Repeat("b", 64)
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "aux digest",
			body: `{"status":"Pulling from library/nginx","id":"latest"}` + "\n" +
				`{"aux":{"Digest":"` + digestA + `"}}` + "\n",
			want: digestA,
		},
		{
			name: "aux id",
			body: `{"aux":{"ID":"` + digestB + `"}}` + "\n",
			want: digestB,
		},
		{
			name: "status line",
			body: `{"status":"Digest: ` + digestA + `"}` + "\n",
			want: digestA,
		},
		{
			name: "last aux digest wins",
			body: `{"aux":{"Digest":"` + digestA + `"}}` + "\n" +
				`{"aux":{"Digest":"` + digestB + `"}}` + "\n",
			want: digestB,
		},
		{
			name: "aux digest beats a status line",
			body: `{"status":"Digest: ` + digestB + `"}` + "\n" +
				`{"aux":{"Digest":"` + digestA + `"}}` + "\n",
			want: digestA,
		},
		{
			name: "aux id beats a status line",
			body: `{"status":"Digest: ` + digestA + `"}` + "\n" +
				`{"aux":{"ID":"` + digestB + `"}}` + "\n",
			want: digestB,
		},
		{
			name: "unknown fields and a malformed line are skipped",
			body: `{"status":"Pulling fs layer","id":"aaa111","unknown":{"nested":true}}` + "\n" +
				"not json at all\n" +
				`{"status":"Digest: ` + digestA + `"}` + "\n",
			want: digestA,
		},
		{
			name: "nothing to derive",
			body: `{"status":"Pulling fs layer","id":"aaa111"}` + "\n",
			want: "",
		},
		{
			// A stream that stops mid-message says nothing about the pull having
			// failed: the line is skipped and what came before it stands.
			name: "a truncated final line is ignored",
			body: `{"status":"Digest: ` + digestA + `"}` + "\n" + `{"status":"Pulling from library/ngin`,
			want: digestA,
		},
		{
			name: "an aux value that is not a digest is not reported",
			body: `{"aux":{"ID":"sha256:short"}}` + "\n",
			want: "",
		},
		{
			name: "empty stream",
			body: "",
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := decodePullStream(strings.NewReader(tc.body), nil)
			if err != nil {
				t.Fatalf("decodePullStream: %v", err)
			}
			if got != tc.want {
				t.Errorf("digest = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDecodePullStreamReportsProgress covers the progress callback: every message
// carrying a status, an id or progress is reported in order, and a message that
// carries none of them is not.
func TestDecodePullStreamReportsProgress(t *testing.T) {
	t.Parallel()

	digest := "sha256:" + strings.Repeat("c", 64)
	// The final line is a message the stream stopped part way through, with no
	// terminator: it is skipped like the malformed line above it rather than
	// reported as progress or as a failure.
	body := strings.Join([]string{
		`{"status":"Pulling fs layer","id":"aaa111"}`,
		`{"status":"Downloading","id":"aaa111","progress":"[==>   ] 1MB/5MB","progressDetail":{"current":1,"total":5}}`,
		`{"status":"Pulling from library/nginx","id":"latest"}`,
		`{}`,
		`not json at all`,
		``,
		`{"aux":{"ID":"` + digest + `"}}`,
	}, "\n") + "\n" + `{"status":"Trunca`

	var got []PullProgress
	decoded, err := decodePullStream(strings.NewReader(body), func(progress PullProgress) {
		got = append(got, progress)
	})
	if err != nil {
		t.Fatalf("decodePullStream: %v", err)
	}
	want := []PullProgress{
		{Status: "Pulling fs layer", ID: "aaa111"},
		{Status: "Downloading", ID: "aaa111", Progress: "[==>   ] 1MB/5MB"},
		{Status: "Pulling from library/nginx", ID: "latest"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("progress =\n%+v\nwant\n%+v", got, want)
	}
	if decoded != digest {
		t.Errorf("digest = %q, want %q", decoded, digest)
	}
}

// TestDecodePullStreamAcceptsANilProgressCallback covers the caller that wants the
// digest and nothing else.
func TestDecodePullStreamAcceptsANilProgressCallback(t *testing.T) {
	t.Parallel()

	digest, err := decodePullStream(strings.NewReader(`{"status":"Pulling","id":"x"}`+"\n"), nil)
	if err != nil {
		t.Fatalf("decodePullStream: %v", err)
	}
	if digest != "" {
		t.Errorf("digest = %q, want empty", digest)
	}
}

// TestDecodePullStreamStopsOnADaemonRefusal covers the stream that reports the
// pull failed: the refusal ends the pull with the daemon's own message, and
// nothing after it is read.
func TestDecodePullStreamStopsOnADaemonRefusal(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		line string
		want string
	}{
		{
			name: "errorDetail",
			line: `{"errorDetail":{"message":"manifest unknown"},"error":"manifest unknown"}`,
			want: "manifest unknown",
		},
		{
			name: "error only",
			line: `{"error":"pull access denied"}`,
			want: "pull access denied",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body := strings.Join([]string{
				`{"status":"Pulling fs layer","id":"aaa111"}`,
				tc.line,
				`{"status":"never read"}`,
			}, "\n") + "\n"

			var reported int
			_, err := decodePullStream(strings.NewReader(body), func(PullProgress) { reported++ })
			dockerErr := assertDockerError(t, err, CodeDaemonError, VerbImagePull)
			if !strings.Contains(dockerErr.Error(), tc.want) {
				t.Errorf("error = %q, want it to carry the daemon's message %q", dockerErr, tc.want)
			}
			if reported != 1 {
				t.Errorf("progress was called %d times, want the one message before the refusal", reported)
			}
		})
	}
}

// TestDecodePullStreamRefusesAnOversizedLine covers the line ceiling: a line past
// maxPullLineBytes is a malformed stream, and abandoning the pull beats growing
// the agent's memory.
func TestDecodePullStreamRefusesAnOversizedLine(t *testing.T) {
	t.Parallel()

	_, err := decodePullStream(strings.NewReader(strings.Repeat("x", maxPullLineBytes+1)), nil)
	if err == nil {
		t.Fatal("decodePullStream over a line past the ceiling = nil, want the stream refused")
	}
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Errorf("error = %v, want it to wrap bufio.ErrTooLong", err)
	}
	if classified := classifyError(VerbImagePull, err); classified.Code != CodeDaemonError {
		t.Errorf("classified code = %q, want %q", classified.Code, CodeDaemonError)
	}
}

// TestDecodePullStreamSurfacesAReadFailure covers the stream dying rather than
// ending: the read error is kept for the caller to classify, so a reset
// connection still reads as unavailability.
func TestDecodePullStreamSurfacesAReadFailure(t *testing.T) {
	t.Parallel()

	_, err := decodePullStream(failingBody{err: syscall.ECONNRESET}, nil)
	if !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("error = %v, want the read failure preserved", err)
	}
	if classified := classifyError(VerbImagePull, err); classified.Code != CodeRuntimeUnavailable {
		t.Errorf("classified code = %q, want %q", classified.Code, CodeRuntimeUnavailable)
	}
}

// ---------------------------------------------------------------------------
// The seven calls, driven through the SDK against a fake daemon
// ---------------------------------------------------------------------------

// fakeDaemon is a minimal stand-in for the Docker Engine API: enough of its HTTP
// surface for each of the seven calls to go through the real SDK, request
// building, response parsing, error handling and all. It answers on a unix socket
// inside the test's own temporary directory rather than on a port, so the suite
// needs no Docker daemon, binds nothing on the network and leaves nothing behind.
type fakeDaemon struct {
	address string

	mu       sync.Mutex
	requests []fakeRequest

	handler func(w http.ResponseWriter, r *http.Request, route string)
}

// fakeRequest is one request the SDK made, recorded so a test can assert on what
// was actually asked for.
type fakeRequest struct {
	method string
	route  string
	query  url.Values
}

// versionPrefixPattern matches the API version prefix the SDK puts on every
// versioned path, so a handler can switch on the route itself.
var versionPrefixPattern = regexp.MustCompile(`^/v\d+\.\d+(?:\.\d+)?`)

// newFakeDaemon starts a fake daemon on a unix socket in the test's temporary
// directory, answers the SDK's API-version ping itself and routes every other
// request to handler.
func newFakeDaemon(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, route string)) *fakeDaemon {
	t.Helper()
	daemon := &fakeDaemon{handler: handler}

	socketPath := filepath.Join(t.TempDir(), "fake-docker.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Skipf("cannot bind a unix socket on this host: %v", err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := versionPrefixPattern.ReplaceAllString(r.URL.Path, "")
		daemon.mu.Lock()
		daemon.requests = append(daemon.requests, fakeRequest{method: r.Method, route: route, query: r.URL.Query()})
		daemon.mu.Unlock()

		if route == "/_ping" {
			w.Header().Set("Api-Version", "1.47")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("OK"))
			return
		}
		handler(w, r, route)
	}))
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)

	daemon.address = "unix://" + socketPath
	return daemon
}

// recorded returns every request the SDK made, in order.
func (d *fakeDaemon) recorded() []fakeRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]fakeRequest, len(d.requests))
	copy(out, d.requests)
	return out
}

// requestsFor returns the requests made for one route, in order.
func (d *fakeDaemon) requestsFor(route string) []fakeRequest {
	var out []fakeRequest
	for _, request := range d.recorded() {
		if request.route == route {
			out = append(out, request)
		}
	}
	return out
}

// clientFor builds a Client pointed at the fake daemon with the given container
// label filter.
func (d *fakeDaemon) clientFor(t *testing.T, labelFilter string) *Client {
	t.Helper()
	client, err := New(config.Docker{SocketPath: d.address, ContainerLabelFilter: labelFilter})
	if err != nil {
		t.Fatalf("New(SocketPath=%q): %v", d.address, err)
	}
	return client
}

// writeJSON answers as the daemon does: a JSON body with the matching content
// type, which is what the SDK's error decoding insists on.
func writeJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Errorf("encoding a fake daemon response: %v", err)
	}
}

// TestListAgainstAFakeDaemonAsksForEveryContainerAndFiltersByLabel covers the
// list call end to end: it asks for stopped containers too, it sends the host's
// label filter to the daemon, and it still refuses in memory a container the
// daemon returned outside the filter, because a daemon is not obliged to honour
// every filter it is given.
func TestListAgainstAFakeDaemonAsksForEveryContainerAndFiltersByLabel(t *testing.T) {
	t.Parallel()

	inside := container.Summary{
		ID:     strings.Repeat("a", 64),
		Names:  []string{"/zeta"},
		Image:  "fleetview/demo:latest",
		State:  container.StateRunning,
		Status: "Up 2 minutes",
		Labels: map[string]string{"fleetview.host": "sim-a"},
		Ports:  []container.PortSummary{{PrivatePort: 80, PublicPort: 8080, Type: "tcp"}},
	}
	alsoInside := container.Summary{
		ID:     strings.Repeat("b", 64),
		Names:  []string{"/alpha"},
		Image:  "redis:8",
		State:  container.StateExited,
		Status: "Exited (0) 4 seconds ago",
		Labels: map[string]string{"fleetview.host": "sim-a"},
	}
	outside := container.Summary{
		ID:     strings.Repeat("c", 64),
		Names:  []string{"/another-host"},
		Image:  "nginx:1.27",
		State:  container.StateRunning,
		Labels: map[string]string{"fleetview.host": "sim-b"},
	}

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		if r.Method != http.MethodGet || route != "/containers/json" {
			http.NotFound(w, r)
			return
		}
		writeJSON(t, w, []container.Summary{inside, outside, alsoInside})
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")

	containers, err := client.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	requests := daemon.requestsFor("/containers/json")
	if len(requests) != 1 {
		t.Fatalf("the daemon saw %d list requests, want 1", len(requests))
	}
	if got := requests[0].query.Get("all"); got != "1" {
		t.Errorf("all = %q, want 1 so stopped containers are listed", got)
	}
	var filters map[string]map[string]bool
	if err := json.Unmarshal([]byte(requests[0].query.Get("filters")), &filters); err != nil {
		t.Fatalf("filters query = %q, want the label filter as JSON: %v", requests[0].query.Get("filters"), err)
	}
	if !filters["label"]["fleetview.host=sim-a"] {
		t.Errorf("filters = %v, want the host's label filter on the query", filters)
	}

	if len(containers) != 2 {
		t.Fatalf("List returned %d containers %+v, want the 2 inside the filter", len(containers), containers)
	}
	if containers[0].Name != "alpha" || containers[1].Name != "zeta" {
		t.Errorf("names = %q, %q, want the list sorted by name", containers[0].Name, containers[1].Name)
	}
	if containers[0].State != "exited" || containers[1].State != "running" {
		t.Errorf("states = %q, %q, want stopped containers beside running ones", containers[0].State, containers[1].State)
	}
}

// TestListWithNoLabelFilterKeepsEveryContainer covers the host configured with no
// label filter: the whole daemon is its inventory, so a container carrying no
// label at all is returned beside the labelled ones, still ordered by name.
func TestListWithNoLabelFilterKeepsEveryContainer(t *testing.T) {
	t.Parallel()

	summaries := []container.Summary{
		{
			ID:     strings.Repeat("a", 64),
			Names:  []string{"/zeta"},
			State:  container.StateRunning,
			Labels: map[string]string{"fleetview.host": "sim-a"},
		},
		{
			ID:     strings.Repeat("b", 64),
			Names:  []string{"/alpha"},
			State:  container.StateExited,
			Labels: map[string]string{"fleetview.host": "sim-b"},
		},
		{
			ID:    strings.Repeat("c", 64),
			Names: []string{"/no-labels"},
			State: container.StateRunning,
		},
		{
			// Two containers sharing a name, so the search for a stable order
			// reaches the id tie-break.
			ID:    strings.Repeat("9", 64),
			Names: []string{"/dup"},
			State: container.StateExited,
		},
		{
			ID:    strings.Repeat("0", 64),
			Names: []string{"/dup"},
			State: container.StateRunning,
		},
	}

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		if r.Method != http.MethodGet || route != "/containers/json" {
			http.NotFound(w, r)
			return
		}
		writeJSON(t, w, summaries)
	})
	client := daemon.clientFor(t, "")

	containers, err := client.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(containers) != len(summaries) {
		t.Fatalf("List returned %d containers %+v, want all %d", len(containers), containers, len(summaries))
	}
	for index, want := range []string{"alpha", "dup", "dup", "no-labels", "zeta"} {
		if containers[index].Name != want {
			t.Errorf("containers[%d].Name = %q, want %q in name order", index, containers[index].Name, want)
		}
	}
	if containers[1].ID != strings.Repeat("0", 64) || containers[2].ID != strings.Repeat("9", 64) {
		t.Errorf("the two containers named dup came back as %q and %q, want them ordered by id",
			containers[1].ID, containers[2].ID)
	}

	requests := daemon.requestsFor("/containers/json")
	if len(requests) != 1 {
		t.Fatalf("the daemon saw %d list requests, want 1", len(requests))
	}
	if got := requests[0].query.Get("filters"); strings.Contains(got, "label") {
		t.Errorf("filters = %q, want no label filter on the query when none is configured", got)
	}
}

// TestListAgainstAFailingDaemonIsADaemonError covers the other classification: a
// daemon that answers with an error has answered, so the failure is the daemon's
// and not the runtime's.
func TestListAgainstAFailingDaemonIsADaemonError(t *testing.T) {
	t.Parallel()

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(t, w, map[string]string{"message": "the daemon is unwell"})
	})
	client := daemon.clientFor(t, "")

	_, err := client.List(context.Background())
	dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerList)
	if !strings.Contains(dockerErr.Error(), "the daemon is unwell") {
		t.Errorf("error = %q, want the daemon's own message", dockerErr)
	}
	if IsUnavailable(err) {
		t.Errorf("IsUnavailable(%v) = true, want false for a daemon that answered", err)
	}
}

// TestInspectAgainstAFakeDaemonRefusesAContainerOutsideTheLabelFilter covers both
// answers an inspect can give: the detail of a container inside the filter, and a
// policy refusal for one outside it — whose existence the daemon confirmed but
// this agent may not see.
func TestInspectAgainstAFakeDaemonRefusesAContainerOutsideTheLabelFilter(t *testing.T) {
	t.Parallel()

	inside := container.InspectResponse{
		ID:     strings.Repeat("a", 64),
		Name:   "/api",
		Image:  "sha256:" + strings.Repeat("d", 64),
		State:  &container.State{Status: container.StateRunning, Pid: 77},
		Config: &container.Config{Image: "fleetview/demo:latest", Labels: map[string]string{"fleetview.host": "sim-a"}},
	}
	outside := container.InspectResponse{
		ID:     strings.Repeat("c", 64),
		Name:   "/another-host",
		Config: &container.Config{Image: "nginx:1.27", Labels: map[string]string{"fleetview.host": "sim-b"}},
	}

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case r.Method == http.MethodGet && route == "/containers/"+inside.ID+"/json":
			writeJSON(t, w, inside)
		case r.Method == http.MethodGet && route == "/containers/"+outside.ID+"/json":
			writeJSON(t, w, outside)
		default:
			http.NotFound(w, r)
		}
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")
	ctx := context.Background()

	detail, err := client.Inspect(ctx, inside.ID)
	if err != nil {
		t.Fatalf("Inspect of a container inside the filter: %v", err)
	}
	if detail.PID != 77 || detail.State != "running" || detail.Name != "api" {
		t.Errorf("detail = %+v, want the daemon's own view of the container", detail)
	}

	_, err = client.Inspect(ctx, outside.ID)
	assertDockerError(t, err, CodeVerbNotAllowed, VerbContainerInspect)

	_, err = client.Inspect(ctx, strings.Repeat("f", 64))
	assertDockerError(t, err, CodeDaemonError, VerbContainerInspect)
}

// TestLogsAgainstAFakeDaemonStreamsDemultiplexedLines covers the log call end to
// end: the inspect decides the framing, the daemon's multiplexed body arrives
// over HTTP, and what leaves the stream is whole lines with their times.
func TestLogsAgainstAFakeDaemonStreamsDemultiplexedLines(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)
	inspected := container.InspectResponse{
		ID:   id,
		Name: "/api",
		Config: &container.Config{
			Image:  "fleetview/demo:latest",
			Tty:    false,
			Labels: map[string]string{"fleetview.host": "sim-a"},
		},
	}
	body := bytes.Join([][]byte{
		logFrame(frameStreamStdout, "2026-05-04T10:15:30Z first\n2026-05-04T10:15:31Z sec"),
		logFrame(frameStreamStdout, "ond\n"),
	}, nil)

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case r.Method == http.MethodGet && route == "/containers/"+id+"/json":
			writeJSON(t, w, inspected)
		case r.Method == http.MethodGet && route == "/containers/"+id+"/logs":
			w.Header().Set("Content-Type", "application/vnd.docker.raw-stream")
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")

	since := time.Unix(1777712730, 0)
	stream, err := client.Logs(context.Background(), id, LogOptions{
		Follow:     true,
		Timestamps: true,
		Tail:       "200",
		Since:      since,
	})
	if err != nil {
		t.Fatalf("Logs: %v", err)
	}

	var lines []LogLine
	for {
		line, err := stream.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		lines = append(lines, line)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("Close = %v, want nil", err)
	}
	assertLogLines(t, lines, []LogLine{
		{Stream: StreamStdout, At: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC), Text: "first"},
		{Stream: StreamStdout, At: time.Date(2026, 5, 4, 10, 15, 31, 0, time.UTC), Text: "second"},
	})

	requests := daemon.requestsFor("/containers/" + id + "/logs")
	if len(requests) != 1 {
		t.Fatalf("the daemon saw %d log requests, want 1", len(requests))
	}
	wantQuery := map[string]string{
		"stdout":     "1",
		"stderr":     "1",
		"follow":     "1",
		"timestamps": "1",
		"tail":       "200",
		"since":      strconv.FormatInt(since.Unix(), 10),
	}
	for name, want := range wantQuery {
		if got := requests[0].query.Get(name); got != want {
			t.Errorf("logs query %s = %q, want %q", name, got, want)
		}
	}
}

// TestLifecycleActionsAgainstAFakeDaemon covers start, stop and restart through
// the SDK: each inspects before it acts, calls the daemon, inspects again to
// report the state it left behind, and gives stop and restart the explicit grace
// period.
func TestLifecycleActionsAgainstAFakeDaemon(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)
	var (
		mu    sync.Mutex
		state = container.StateExited
	)
	setState := func(next container.ContainerState) {
		mu.Lock()
		state = next
		mu.Unlock()
	}

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case r.Method == http.MethodGet && route == "/containers/"+id+"/json":
			mu.Lock()
			current := state
			mu.Unlock()
			writeJSON(t, w, container.InspectResponse{
				ID:   id,
				Name: "/api",
				State: &container.State{
					Status: current,
					Pid:    9,
				},
				Config: &container.Config{
					Image:  "fleetview/demo:latest",
					Labels: map[string]string{"fleetview.host": "sim-a"},
				},
			})
		case r.Method == http.MethodPost && route == "/containers/"+id+"/start":
			setState(container.StateRunning)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && route == "/containers/"+id+"/stop":
			setState(container.StateExited)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && route == "/containers/"+id+"/restart":
			setState(container.StateRunning)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")
	ctx := context.Background()

	started, err := client.Start(ctx, id)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if started.State != "running" {
		t.Errorf("Start returned state %q, want the re-inspected %q", started.State, "running")
	}

	stopped, err := client.Stop(ctx, id)
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if stopped.State != "exited" {
		t.Errorf("Stop returned state %q, want the re-inspected %q", stopped.State, "exited")
	}

	restarted, err := client.Restart(ctx, id)
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if restarted.State != "running" {
		t.Errorf("Restart returned state %q, want the re-inspected %q", restarted.State, "running")
	}

	wantCalls := []string{
		"GET /containers/" + id + "/json",
		"POST /containers/" + id + "/start",
		"GET /containers/" + id + "/json",
		"GET /containers/" + id + "/json",
		"POST /containers/" + id + "/stop",
		"GET /containers/" + id + "/json",
		"GET /containers/" + id + "/json",
		"POST /containers/" + id + "/restart",
		"GET /containers/" + id + "/json",
	}
	var gotCalls []string
	for _, request := range daemon.recorded() {
		if request.route == "/_ping" {
			continue
		}
		gotCalls = append(gotCalls, request.method+" "+request.route)
	}
	if !reflect.DeepEqual(gotCalls, wantCalls) {
		t.Errorf("calls =\n%v\nwant\n%v", gotCalls, wantCalls)
	}

	for _, action := range []string{"stop", "restart"} {
		requests := daemon.requestsFor("/containers/" + id + "/" + action)
		if len(requests) != 1 {
			t.Fatalf("%s was called %d times, want 1", action, len(requests))
		}
		if got, want := requests[0].query.Get("t"), strconv.Itoa(stopTimeoutSeconds); got != want {
			t.Errorf("%s timeout = %q, want the explicit %q-second grace period", action, got, want)
		}
	}
}

// TestLifecycleRefusalIsADaemonError covers a daemon that refuses each of the
// three lifecycle actions: the answer is passed through as the daemon's own
// refusal rather than pre-judged, and it names the verb that was refused.
func TestLifecycleRefusalIsADaemonError(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)
	actions := []struct {
		name string
		verb Verb
		call func(ctx context.Context, client *Client) error
	}{
		{
			name: "start",
			verb: VerbContainerStart,
			call: func(ctx context.Context, client *Client) error { _, err := client.Start(ctx, id); return err },
		},
		{
			name: "stop",
			verb: VerbContainerStop,
			call: func(ctx context.Context, client *Client) error { _, err := client.Stop(ctx, id); return err },
		},
		{
			name: "restart",
			verb: VerbContainerRestart,
			call: func(ctx context.Context, client *Client) error { _, err := client.Restart(ctx, id); return err },
		},
	}
	for _, action := range actions {
		t.Run(action.name, func(t *testing.T) {
			t.Parallel()

			daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
				switch {
				case r.Method == http.MethodGet && route == "/containers/"+id+"/json":
					writeJSON(t, w, container.InspectResponse{
						ID:     id,
						Name:   "/api",
						State:  &container.State{Status: container.StateRunning},
						Config: &container.Config{Labels: map[string]string{"fleetview.host": "sim-a"}},
					})
				case r.Method == http.MethodPost && route == "/containers/"+id+"/"+action.name:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					writeJSON(t, w, map[string]string{"message": "container is not running"})
				default:
					http.NotFound(w, r)
				}
			})
			client := daemon.clientFor(t, "fleetview.host=sim-a")

			err := action.call(context.Background(), client)
			dockerErr := assertDockerError(t, err, CodeDaemonError, action.verb)
			if !strings.Contains(dockerErr.Error(), "container is not running") {
				t.Errorf("error = %q, want the daemon's refusal carried through", dockerErr)
			}
		})
	}
}

// TestReInspectAfterAnActionNamesTheInspectVerb covers the half-failure: the
// container action itself succeeded and the re-read that reports the resulting
// state failed, which must name ContainerInspect so an operator is told which of
// the two calls actually broke.
func TestReInspectAfterAnActionNamesTheInspectVerb(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)
	var (
		mu    sync.Mutex
		reads int
	)
	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case r.Method == http.MethodGet && route == "/containers/"+id+"/json":
			mu.Lock()
			reads++
			read := reads
			mu.Unlock()
			if read > 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				writeJSON(t, w, map[string]string{"message": "the daemon is unwell"})
				return
			}
			writeJSON(t, w, container.InspectResponse{
				ID:     id,
				Name:   "/api",
				State:  &container.State{Status: container.StateExited},
				Config: &container.Config{Labels: map[string]string{"fleetview.host": "sim-a"}},
			})
		case r.Method == http.MethodPost && route == "/containers/"+id+"/start":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")

	_, err := client.Start(context.Background(), id)
	dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerInspect)
	if !strings.Contains(dockerErr.Error(), "the daemon is unwell") {
		t.Errorf("error = %q, want the re-read's own failure carried through", dockerErr)
	}
	if requests := daemon.requestsFor("/containers/" + id + "/start"); len(requests) != 1 {
		t.Errorf("start was called %d times, want the action to run before the re-read failed", len(requests))
	}
}

// TestLogsRefusalIsADaemonError covers a daemon that will not hand over a
// container's logs: the failure names ContainerLogs rather than the inspect that
// preceded it, so the channel can say which surface is broken.
func TestLogsRefusalIsADaemonError(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 64)
	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		switch {
		case r.Method == http.MethodGet && route == "/containers/"+id+"/json":
			writeJSON(t, w, container.InspectResponse{
				ID:     id,
				Name:   "/api",
				Config: &container.Config{Labels: map[string]string{"fleetview.host": "sim-a"}},
			})
		case r.Method == http.MethodGet && route == "/containers/"+id+"/logs":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(t, w, map[string]string{"message": "log driver does not support reading"})
		default:
			http.NotFound(w, r)
		}
	})
	client := daemon.clientFor(t, "fleetview.host=sim-a")

	_, err := client.Logs(context.Background(), id, LogOptions{Follow: true})
	dockerErr := assertDockerError(t, err, CodeDaemonError, VerbContainerLogs)
	if !strings.Contains(dockerErr.Error(), "log driver does not support reading") {
		t.Errorf("error = %q, want the daemon's refusal carried through", dockerErr)
	}
}

// TestPullRequestRefusalIsADaemonError covers a pull the daemon refuses before
// any progress stream exists, which is how a registry it cannot reach answers:
// the failure names ImagePull and keeps the daemon's own message.
func TestPullRequestRefusalIsADaemonError(t *testing.T) {
	t.Parallel()

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		if r.Method != http.MethodPost || route != "/images/create" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		writeJSON(t, w, map[string]string{"message": "registry is unreachable"})
	})
	client := daemon.clientFor(t, "")

	_, err := client.Pull(context.Background(), "nginx:1.27", nil)
	dockerErr := assertDockerError(t, err, CodeDaemonError, VerbImagePull)
	if !strings.Contains(dockerErr.Error(), "registry is unreachable") {
		t.Errorf("error = %q, want the daemon's refusal carried through", dockerErr)
	}
}

// TestPullAgainstAFakeDaemonStreamsProgressAndReportsTheDigest covers the pull
// end to end: the reference is split into the daemon's query, the progress stream
// is decoded message by message, and the digest comes out of the stream itself.
func TestPullAgainstAFakeDaemonStreamsProgressAndReportsTheDigest(t *testing.T) {
	t.Parallel()

	digest := "sha256:" + strings.Repeat("a", 64)
	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		if r.Method != http.MethodPost || route != "/images/create" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(strings.Join([]string{
			`{"status":"Pulling from library/nginx","id":"latest"}`,
			`{"status":"Downloading","id":"layer1","progress":"[==>   ]"}`,
			`{"aux":{"Digest":"` + digest + `"}}`,
		}, "\n") + "\n"))
	})
	client := daemon.clientFor(t, "")

	var progress []PullProgress
	result, err := client.Pull(context.Background(), "nginx:1.27", func(next PullProgress) {
		progress = append(progress, next)
	})
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if result.Reference != "nginx:1.27" {
		t.Errorf("Reference = %q, want the pulled reference", result.Reference)
	}
	if result.Digest != digest {
		t.Errorf("Digest = %q, want %q from the pull stream", result.Digest, digest)
	}
	wantProgress := []PullProgress{
		{Status: "Pulling from library/nginx", ID: "latest"},
		{Status: "Downloading", ID: "layer1", Progress: "[==>   ]"},
	}
	if !reflect.DeepEqual(progress, wantProgress) {
		t.Errorf("progress =\n%+v\nwant\n%+v", progress, wantProgress)
	}

	requests := daemon.requestsFor("/images/create")
	if len(requests) != 1 {
		t.Fatalf("the daemon saw %d pull requests, want 1", len(requests))
	}
	// The SDK resolves the reference's short form before it asks, so the daemon
	// is given the fully qualified image.
	if got := requests[0].query.Get("fromImage"); got != "docker.io/library/nginx" {
		t.Errorf("fromImage = %q, want %q", got, "docker.io/library/nginx")
	}
	if got := requests[0].query.Get("tag"); got != "1.27" {
		t.Errorf("tag = %q, want %q", got, "1.27")
	}
}

// TestPullRefusalTouchesNoDaemon holds the plan 0.4.3 ordering against a real
// connection: a refused reference produces no request at all, not even the ping
// the SDK would make first.
func TestPullRefusalTouchesNoDaemon(t *testing.T) {
	t.Parallel()

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		http.NotFound(w, r)
	})
	client := daemon.clientFor(t, "")

	_, err := client.Pull(context.Background(), "nginx; rm -rf /", nil)
	assertDockerError(t, err, CodeInvalidReference, VerbImagePull)
	if recorded := daemon.recorded(); len(recorded) != 0 {
		t.Errorf("the daemon saw %d requests, want none for a refused reference", len(recorded))
	}
}

// TestPullInStreamRefusalAgainstAFakeDaemon covers the daemon reporting the pull
// failed inside a 200 response, which is how a registry refusal arrives.
func TestPullInStreamRefusalAgainstAFakeDaemon(t *testing.T) {
	t.Parallel()

	daemon := newFakeDaemon(t, func(w http.ResponseWriter, r *http.Request, route string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"errorDetail":{"message":"manifest unknown"},"error":"manifest unknown"}` + "\n"))
	})
	client := daemon.clientFor(t, "")

	_, err := client.Pull(context.Background(), "nginx:9.9", nil)
	dockerErr := assertDockerError(t, err, CodeDaemonError, VerbImagePull)
	if !strings.Contains(dockerErr.Error(), "manifest unknown") {
		t.Errorf("error = %q, want the registry's refusal carried through", dockerErr)
	}
}

// TestSortPortsOrdersByEveryField covers the tie-breakers: two snapshots of an
// unchanged host have to compare equal, so ports that share a private port are
// still ordered by the host port, then the protocol, then the address.
func TestSortPortsOrdersByEveryField(t *testing.T) {
	t.Parallel()

	ports := []Port{
		{Private: 443, Public: 8443, Type: "tcp", IP: "192.0.2.1"},
		{Private: 443, Public: 8443, Type: "tcp", IP: "127.0.0.1"},
		{Private: 443, Public: 8443, Type: "udp", IP: "127.0.0.1"},
		{Private: 443, Public: 9443, Type: "tcp"},
		{Private: 80, Type: "tcp"},
	}
	sortPorts(ports)
	want := []Port{
		{Private: 80, Type: "tcp"},
		{Private: 443, Public: 8443, Type: "tcp", IP: "127.0.0.1"},
		{Private: 443, Public: 8443, Type: "tcp", IP: "192.0.2.1"},
		{Private: 443, Public: 8443, Type: "udp", IP: "127.0.0.1"},
		{Private: 443, Public: 9443, Type: "tcp"},
	}
	if !reflect.DeepEqual(ports, want) {
		t.Errorf("sortPorts left\n%+v\nwant\n%+v", ports, want)
	}
}

// TestLogStreamReportsCorruptFraming covers the pump's feed error path: a frame
// header that cannot be trusted ends the stream with a daemon error, after the
// lines that preceded it have been delivered.
func TestLogStreamReportsCorruptFraming(t *testing.T) {
	t.Parallel()

	body := append(logFrame(frameStreamStdout, "good\n"), []byte{frameStreamStderr, 0, 0, 1, 0, 0, 0, 4}...)
	stream := newLogStream(io.NopCloser(bytes.NewReader(body)), false, false)
	defer func() { _ = stream.Close() }()

	line, err := stream.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if line.Text != "good" {
		t.Errorf("line = %+v, want the line decoded before the corrupt header", line)
	}
	dockerErr := assertDockerError(t, mustNextError(t, stream), CodeDaemonError, VerbContainerLogs)
	if !strings.Contains(dockerErr.Error(), "reserved") {
		t.Errorf("error = %q, want it to name the reserved bytes", dockerErr)
	}
}

// TestLogStreamReportsATruncatedStream covers the pump's last batch: a stream
// that ends mid-frame delivers the bytes it received as a line and then the
// truncation, rather than ending as if the container had stopped writing.
func TestLogStreamReportsATruncatedStream(t *testing.T) {
	t.Parallel()

	header := make([]byte, frameHeaderSize)
	header[0] = frameStreamStdout
	binary.BigEndian.PutUint32(header[4:8], 9)

	body := append(append([]byte{}, header...), []byte("short")...)
	stream := newLogStream(io.NopCloser(bytes.NewReader(body)), false, false)
	defer func() { _ = stream.Close() }()

	line, err := stream.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if line.Text != "short" {
		t.Errorf("line = %+v, want the payload that did arrive", line)
	}
	dockerErr := assertDockerError(t, mustNextError(t, stream), CodeDaemonError, VerbContainerLogs)
	if !strings.Contains(dockerErr.Error(), "short of a frame") {
		t.Errorf("error = %q, want it to say the stream ended short of a frame", dockerErr)
	}
}

// mustNextError asks a stream for its next line and fails the test if it produced
// one, for the cases where the error is the point.
func mustNextError(t *testing.T, stream *LogStream) error {
	t.Helper()
	line, err := stream.Next(context.Background())
	if err == nil {
		t.Fatalf("Next returned the line %+v, want an error", line)
	}
	return err
}

// chunkedBody hands its bytes out one chunk per Read, so a test can decide how
// many batches the reader goroutine produces.
type chunkedBody struct {
	data  []byte
	chunk int
}

func (b *chunkedBody) Read(p []byte) (int, error) {
	if len(b.data) == 0 {
		return 0, io.EOF
	}
	size := min(b.chunk, min(len(p), len(b.data)))
	n := copy(p[:size], b.data[:size])
	b.data = b.data[size:]
	return n, nil
}

func (b *chunkedBody) Close() error { return nil }

// TestLogStreamCloseReleasesAReaderWaitingOnTheQueue is the backpressure side of
// Close: a consumer that stops reading fills the delivery queue, the reader
// goroutine waits on it, and Close has to release it rather than hang.
func TestLogStreamCloseReleasesAReaderWaitingOnTheQueue(t *testing.T) {
	t.Parallel()

	var data []byte
	for range logDeliverQueue * 5 {
		data = append(data, logFrame(frameStreamStdout, "line\n")...)
	}
	stream := newLogStream(&chunkedBody{data: data, chunk: len(data) / (logDeliverQueue * 5)}, false, false)

	closed := make(chan error, 1)
	go func() { closed <- stream.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked on a reader waiting for a consumer")
	}
	if _, err := stream.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Errorf("Next after Close = %v, want io.EOF", err)
	}
}

// TestContainerMarshalsTheWireContract pins the JSON keys of Container and Port.
// These two types are what the control channel answers docker.list and the
// lifecycle calls with, so their keys are the contract the backend's
// app.schemas.agent.ContainerInfo validates and the backend's
// app.schemas.containers.ContainerPort — with the dashboard's Container and
// ContainerPort — declares. Without the tags encoding/json would emit Go field
// names, which the backend refuses, leaving the container view unreadable.
func TestContainerMarshalsTheWireContract(t *testing.T) {
	t.Parallel()

	value := Container{
		ID:             "3f4a1b2c3d4e",
		Name:           "web-1",
		Image:          "nginx:1.27",
		ImageDigest:    "sha256:" + strings.Repeat("a", 64),
		State:          "running",
		Status:         "Up 3 hours",
		ComposeProject: "demo",
		Ports: []Port{
			{Private: 80, Public: 8080, Type: "tcp", IP: "0.0.0.0"},
			{Private: 443, Type: "tcp"},
		},
		Labels:  map[string]string{"fleetview.host": "sim-a"},
		Created: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC),
	}

	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json.Marshal(Container): %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(Container): %v", err)
	}

	wantKeys := []string{
		"id", "name", "image", "image_digest", "state", "status",
		"compose_project", "ports", "labels", "created",
	}
	if len(decoded) != len(wantKeys) {
		t.Fatalf("Container JSON keys = %v, want exactly %v", decoded, wantKeys)
	}
	for _, key := range wantKeys {
		if _, ok := decoded[key]; !ok {
			t.Errorf("Container JSON has no %q key; got %v", key, decoded)
		}
	}
	if decoded["id"] != "3f4a1b2c3d4e" || decoded["name"] != "web-1" {
		t.Errorf("Container identity = (%v, %v), want (3f4a1b2c3d4e, web-1)",
			decoded["id"], decoded["name"])
	}

	ports, ok := decoded["ports"].([]any)
	if !ok || len(ports) != 2 {
		t.Fatalf("ports = %#v, want two port objects", decoded["ports"])
	}
	wantPorts := []map[string]any{
		{"private_port": float64(80), "public_port": float64(8080), "type": "tcp", "ip": "0.0.0.0"},
		{"private_port": float64(443), "public_port": float64(0), "type": "tcp", "ip": ""},
	}
	for i, want := range wantPorts {
		port, ok := ports[i].(map[string]any)
		if !ok {
			t.Fatalf("ports[%d] = %#v, want a port object", i, ports[i])
		}
		if !reflect.DeepEqual(port, want) {
			t.Errorf("ports[%d] = %#v, want %#v", i, port, want)
		}
	}
}

// TestEmptyCollectionsMarshalAsEmptyNotNull is the other half of the wire
// contract TestContainerMarshalsTheWireContract pins: a container the daemon
// reported with no ports and no labels must marshal them as [] and {}, never
// null. app.schemas.agent.ContainerInfo types ports as a list and labels as a
// dict and refuses an explicit null for either, so a null would fail the whole
// docker.list answer — and every lifecycle action, which lists first — for an
// ordinary container started without labels or published ports.
func TestEmptyCollectionsMarshalAsEmptyNotNull(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("d", 64)
	cases := []struct {
		name  string
		value any
	}{
		{"listed", containerFromSummary(container.Summary{ID: id, Image: "nginx:1.27"})},
		{"inspected", inspectFromResponse(container.InspectResponse{ID: id, Image: "nginx:1.27"}).detail},
	}
	for _, tc := range cases {
		raw, err := json.Marshal(tc.value)
		if err != nil {
			t.Fatalf("%s: json.Marshal: %v", tc.name, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("%s: json.Unmarshal: %v", tc.name, err)
		}
		ports, ok := decoded["ports"].([]any)
		if !ok || len(ports) != 0 {
			t.Errorf("%s: ports = %#v, want an empty array and never null", tc.name, decoded["ports"])
		}
		labels, ok := decoded["labels"].(map[string]any)
		if !ok || len(labels) != 0 {
			t.Errorf("%s: labels = %#v, want an empty object and never null", tc.name, decoded["labels"])
		}
	}
}
