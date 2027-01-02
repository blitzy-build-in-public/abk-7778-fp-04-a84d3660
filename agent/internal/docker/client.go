// Package docker — client.go is the only place fleetview-agent touches a
// Docker daemon.
//
// It holds seven call sites and no more: container list, inspect, logs, start,
// stop, restart and image pull. That closure is checked mechanically — an AST
// test over this file fails when an eighth daemon call appears — because the
// daemon socket is root-equivalent and this file is the whole of the agent's
// power over it. Which container and which image reference may reach those call
// sites is not decided here: each of the seven asks allowlist.go first, so the
// policy has exactly one home in the package.
//
// Two properties shape the API rather than the implementation. A host may
// legitimately have no Docker installed, so New performs no I/O and does not
// fail because a socket is missing; an operation against a missing or refusing
// daemon answers CodeRuntimeUnavailable, which lets the rest of that host's
// monitoring carry on and lets the dashboard render "runtime unavailable"
// instead of an empty panel. And the daemon answers a log request with
// multiplexed frames rather than lines, so the demultiplexer lives here and
// LogStream hands its caller whole lines.
//
// No moby/moby type appears in an exported signature: internal/collector and
// internal/channel consume the small types below and never import the SDK.
package docker

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// The fixed limits this file applies. Each is a number a later change will be
// tempted to raise, so each states what it protects.
const (
	// stopTimeoutSeconds is the grace period Stop and Restart give a container
	// before the daemon sends SIGKILL: the daemon's own default, made explicit
	// so that a container ignoring SIGTERM cannot hold an operator's action
	// open indefinitely.
	stopTimeoutSeconds = 10

	// composeProjectLabel is the label the Docker CLI stamps with the compose
	// project a container belongs to.
	composeProjectLabel = "com.docker.compose.project"

	// frameHeaderSize is the length of the daemon's multiplexed log header:
	// one stream-type byte, three reserved bytes, then the payload length.
	frameHeaderSize = 8

	// frameStreamStdout and frameStreamStderr are the stream-type bytes of that
	// header (plan 0.3.3: 1 stdout, 2 stderr, 3 stdin). A log stream carries
	// only the first two, so a header naming anything else is corrupt.
	frameStreamStdout = 1
	frameStreamStderr = 2

	// maxLogFrameBytes is the largest log frame this agent believes. The daemon
	// writes frames no larger than its own log buffer, so a header claiming
	// more than 16 MiB is a corrupt or hostile stream; refusing it before
	// allocating is what stops a garbled length from costing the agent its
	// 50 MB resident-set ceiling (plan 0.1.1, N2).
	maxLogFrameBytes = 16 << 20

	// maxLogLineBytes is the longest partial line a LogStream holds. A
	// container that prints past it has its output split at the ceiling rather
	// than buffered without bound; the 256 KiB ceiling is the per-stream buffer
	// budget of plan 0.2.2.
	maxLogLineBytes = 256 << 10

	// logReadChunkBytes is the buffer a LogStream reads a frame payload in: one
	// read syscall per chunk, and seven of them cover the largest frame.
	logReadChunkBytes = 32 << 10

	// logDeliverQueue is how many decoded batches a LogStream holds before its
	// reader goroutine waits. One batch in flight plus slack keeps a
	// within-budget consumer fed; more than that is memory a slow browser has
	// not earned, and waiting here is the backpressure the pause/resume frames
	// of plan 0.4.5 exist to create.
	logDeliverQueue = 4

	// maxPullLineBytes is the longest pull progress line this agent reads.
	// Progress messages are a few hundred bytes; a line past 1 MiB is a
	// malformed stream rather than progress, and abandoning the pull beats
	// growing the agent's memory.
	maxPullLineBytes = 1 << 20
)

// Container is one container as this agent sees it: small enough to serialise
// straight into a host report, and free of any Docker SDK type.
//
// The JSON tags are the wire contract, not decoration: this type is what
// internal/channel answers docker.list and the three lifecycle calls with, so
// without them encoding/json would put Go field names on the socket and the
// control plane (app.schemas.agent.ContainerInfo) could not read the answer.
// They match internal/collector's Container, which is what a periodic report
// carries, and the dashboard's Container type.
type Container struct {
	// ID is the container's full 64-character id.
	ID string `json:"id"`
	// Name is the container's primary name without the leading slash the daemon
	// prefixes. It falls back to the short id when the daemon reported none.
	Name string `json:"name"`
	// Image is the image reference the container was created from, as the
	// daemon reported it.
	Image string `json:"image"`
	// ImageDigest is the digest the daemon resolved the image to, empty when it
	// reported none. See imageDigest for why an absent digest stays absent.
	ImageDigest string `json:"image_digest"`
	// State is the container's state: created, running, paused, restarting,
	// removing, exited or dead.
	State string `json:"state"`
	// Status is the human-readable status the list call reports ("Up 3 hours").
	// An inspected container has no such string and leaves this empty.
	Status string `json:"status"`
	// ComposeProject is the compose project the container belongs to, empty for
	// a container started outside compose.
	ComposeProject string `json:"compose_project"`
	// Ports are the container's exposed and published ports, sorted so two
	// snapshots of an unchanged host compare equal.
	Ports []Port `json:"ports"`
	// Labels are the container's labels, copied. The label filter is applied to
	// them, and a report serialises them.
	Labels map[string]string `json:"labels"`
	// Created is the container's creation time on the host clock.
	Created time.Time `json:"created"`
}

// Port is one port a container exposes or publishes.
//
// Its JSON keys are the port contract the control plane's
// app.schemas.containers.ContainerPort validates and the dashboard's
// ContainerPort reads: private_port, public_port, type and ip. They match
// internal/collector's ContainerPort, so a port object has the same spelling on
// the control channel as in a report.
type Port struct {
	// Private is the port inside the container.
	Private uint16 `json:"private_port"`
	// Public is the port published on the host, zero when the port is exposed
	// but not published.
	Public uint16 `json:"public_port"`
	// Type is the port's protocol: tcp, udp or sctp.
	Type string `json:"type"`
	// IP is the host address the port is published on, empty when the daemon
	// named none.
	IP string `json:"ip"`
}

// ContainerDetail is a Container plus what only the inspect call answers: the
// process, its exit code, the restart counter and the healthcheck.
type ContainerDetail struct {
	Container
	// PID is the container's process id on the host, zero when it is not
	// running.
	PID int
	// ExitCode is the exit code of the last exit, zero while running.
	ExitCode int
	// RestartCount is how many times the daemon has restarted the container.
	RestartCount int
	// Health is the healthcheck status (healthy, unhealthy, starting), empty
	// when the container declares no healthcheck.
	Health string
	// StartedAt is when the container last started.
	StartedAt time.Time
	// FinishedAt is when the container last stopped.
	FinishedAt time.Time
}

// LogOptions narrows a container log request.
type LogOptions struct {
	// Follow keeps the stream open as the container writes.
	Follow bool
	// Timestamps asks the daemon to prefix each line with its own RFC 3339
	// time, which LogStream then reports as LogLine.At instead of as text.
	Timestamps bool
	// Tail is the number of lines to start from ("200"), or empty for the
	// daemon's default of the whole log.
	Tail string
	// Since only returns lines at or after this time. The zero time asks for
	// the whole log.
	Since time.Time
}

// Stream names which of the two output streams a log line came from.
type Stream uint8

const (
	// StreamStdout is the container's standard output. A TTY container has one
	// stream only, and everything it writes reports as stdout.
	StreamStdout Stream = 1
	// StreamStderr is the container's standard error.
	StreamStderr Stream = 2
)

// LogLine is one complete line of a container's output.
type LogLine struct {
	// Stream is the stream the line came from.
	Stream Stream
	// At is the daemon's timestamp for the line when timestamps were requested
	// and could be read, and the zero time otherwise.
	At time.Time
	// Text is the line without its terminator and, when timestamps were
	// requested, without the timestamp prefix.
	Text string
}

// PullProgress is one progress message from a pull.
type PullProgress struct {
	// Status is the message's status text ("Pulling fs layer", "Downloading").
	Status string
	// ID is the layer or image id the message is about.
	ID string
	// Progress is the human-readable progress the daemon reported ("[==> ]").
	Progress string
}

// PullResult is the outcome of a pull.
type PullResult struct {
	// Reference is the image reference that was pulled.
	Reference string
	// Digest is the sha256 digest the daemon resolved the reference to, empty
	// when the daemon reported none.
	Digest string
}

// Code classifies a Docker operation failure for the caller.
//
// The strings are the contract: internal/channel maps them straight onto
// control-channel frame codes, so they do not change and nothing is added
// without a matching change there. "unknown_container" is deliberately absent —
// the channel produces that from a fresh List before it acts, and by the time a
// call reaches this file the container has a name.
type Code string

const (
	// CodeRuntimeUnavailable means the daemon is not there: no socket, a refused
	// connection, a permission the agent's user does not have. Plan 0.3.3
	// requires this answer so the dashboard can say "runtime unavailable"
	// instead of drawing an empty panel, and so the host's other monitoring
	// carries on.
	CodeRuntimeUnavailable Code = "runtime_unavailable"
	// CodeDaemonError means the daemon answered, and the answer was an error.
	CodeDaemonError Code = "daemon_error"
	// CodeVerbNotAllowed means the policy refuses the call: the verb is not one
	// of the seven, or the container is outside the host's label filter.
	CodeVerbNotAllowed Code = "verb_not_allowed"
	// CodeInvalidReference means the image policy refused the reference before
	// the daemon was asked.
	CodeInvalidReference Code = "invalid_reference"
)

// ErrRuntimeUnavailable is the sentinel every unavailable-daemon error wraps.
// IsUnavailable is the reader for it; internal/channel and the log path use
// that rather than switching on the string.
var ErrRuntimeUnavailable = errors.New("docker: runtime unavailable")

// Error is the only error type this package returns, so a caller classifies a
// failure with errors.As and one comparison instead of parsing text.
//
// The wrapped cause is the daemon's, the SDK's or the kernel's own error, which
// is what Unwrap hands on and what errors.Is and errors.As walk. Nothing in the
// message is request payload: a refused image reference and a refused container
// id are named by reason, never echoed (plan 0.4.3).
type Error struct {
	// Code is what went wrong, in the four classes above.
	Code Code
	// Verb is the daemon call that failed, empty when the failure is not
	// attributable to one call.
	Verb Verb
	// Err is the cause, nil when the code is the whole of it.
	Err error
}

// Error renders the failure as "docker: <Verb>: <Code>: <cause>", leaving the
// verb out when there is none.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var b strings.Builder
	b.WriteString("docker: ")
	if e.Verb != "" {
		b.WriteString(string(e.Verb))
		b.WriteString(": ")
	}
	b.WriteString(string(e.Code))
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap returns the daemon, SDK or syscall cause, so errors.Is and errors.As
// reach it through this type.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches another *Error on its Code alone, so a caller can ask
// errors.Is(err, &Error{Code: CodeInvalidReference}) without holding the error
// this package built. It also answers the ErrRuntimeUnavailable sentinel from
// the code, so an Error that lost its cause still reads as unavailable.
func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	if other, ok := target.(*Error); ok {
		return other != nil && other.Code == e.Code
	}
	return target == ErrRuntimeUnavailable && e.Code == CodeRuntimeUnavailable
}

// IsUnavailable reports whether err is this package's answer to a daemon that
// is not there. It is the check internal/channel and the container log path
// make before they decide whether to fail the surface or the host.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrRuntimeUnavailable)
}

// ---------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------

// Client is this package's whole Docker surface: the daemon connection, the
// policy every call consults, and the socket path the connection was built for.
//
// A Client is immutable once New has returned and safe for concurrent use: the
// SDK client underneath is, and the fields beside it are written once. Build one
// with New — a Client assembled by hand has no connection to make anything on.
type Client struct {
	cli        *client.Client
	policy     *Allowlist
	socketPath string
}

// New builds a Docker client for one host from its validated configuration.
//
// It performs no I/O. A host may have no Docker installed, or a daemon that is
// not running yet, and neither is a reason for the agent to refuse to start: the
// socket is looked for when an operation is attempted, and its absence is
// reported as CodeRuntimeUnavailable from there.
//
// The policy is built first, from config.Docker.Allowlist(), so a configuration
// whose allowlist cannot be built fails here rather than at the first pull.
func New(cfg config.Docker) (*Client, error) {
	dl, err := cfg.Allowlist()
	if err != nil {
		return nil, fmt.Errorf("docker: building the pull policy: %w", err)
	}
	policy, err := NewAllowlist(dl)
	if err != nil {
		return nil, fmt.Errorf("docker: building the allowlist: %w", err)
	}
	socketPath := dl.SocketPath

	// API-version negotiation is the SDK client's default and is left alone: the
	// client asks the daemon for its version on the first request and uses it
	// when it is lower than the newest this client speaks (1.40 to 1.57, plan
	// 0.5.1). Do not add WithAPIVersion, WithAPIVersionFromEnv or FromEnv here:
	// each pins an API version — from the environment, in FromEnv's case — and
	// turns negotiation off, so one older or newer daemon on one host becomes a
	// host whose container surfaces are broken. On a fleet whose daemons are not
	// all the same release, a pinned version is not reproducibility.
	cli, err := client.New(client.WithHost(hostFor(socketPath)))
	if err != nil {
		return nil, fmt.Errorf("docker: building the daemon client: %w", err)
	}

	return &Client{cli: cli, policy: policy, socketPath: socketPath}, nil
}

// SocketPath returns the daemon socket path this client dials: the effective
// path, since config.Docker.Allowlist has already substituted the default when
// the host's configuration named none.
func (c *Client) SocketPath() string { return c.socketPath }

// Policy returns the pull and inventory policy this client enforces, for the
// router's capability report and for saying what a host is allowed.
func (c *Client) Policy() *Allowlist { return c.policy }

// hostFor turns a configured socket path into the host string the SDK client
// takes, which must carry a scheme. A bare path is a filesystem socket and gets
// "unix://"; a value that already names a scheme passes through untouched,
// because "tcp://host:2375" is a legitimate target for a test.
func hostFor(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		trimmed = config.DefaultDockerSocketPath
	}
	if strings.Contains(trimmed, "://") {
		return trimmed
	}
	return "unix://" + trimmed
}

// unixSocketPath reports whether socketPath names a filesystem socket and
// returns the path to stat. A "tcp://" or any other scheme is not one: there is
// no file to look for, and the dial's own error is the only evidence there can
// be.
func unixSocketPath(socketPath string) (string, bool) {
	trimmed := strings.TrimSpace(socketPath)
	if trimmed == "" {
		return "", false
	}
	if scheme, rest, ok := strings.Cut(trimmed, "://"); ok {
		if !strings.EqualFold(scheme, "unix") || rest == "" {
			return "", false
		}
		return rest, true
	}
	return trimmed, true
}

// preflight is the cheap half of the unavailable-daemon check: for a filesystem
// socket it looks for the socket before anything dials it, so an agent on a host
// with no Docker answers at once, deterministically, instead of paying a failed
// connect per call.
//
// It is a fast path and not the boundary. A socket that disappears between the
// stat and the dial is still classified from the dial's error, which is why
// classifyError sits beside it.
func (c *Client) preflight(verb Verb) error {
	path, ok := unixSocketPath(c.socketPath)
	if !ok {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return &Error{
			Code: CodeRuntimeUnavailable,
			Verb: verb,
			Err:  fmt.Errorf("%w: socket %s: %w", ErrRuntimeUnavailable, path, err),
		}
	}
	if info.IsDir() {
		return &Error{
			Code: CodeRuntimeUnavailable,
			Verb: verb,
			Err:  fmt.Errorf("%w: socket %s is a directory", ErrRuntimeUnavailable, path),
		}
	}
	return nil
}

// unreachableTargets are the sentinel errors that mean the daemon could not be
// reached rather than refused the call. The socket is absent (ENOENT,
// os.ErrNotExist), nothing is listening (ECONNREFUSED), the connection died
// (ECONNRESET, net.ErrClosed), or the agent's user may not open it (EACCES —
// membership of the docker group is the host administrator's grant, plan 0.4.3).
var unreachableTargets = [...]error{
	syscall.ENOENT,
	syscall.ECONNREFUSED,
	syscall.ECONNRESET,
	syscall.EACCES,
	os.ErrNotExist,
	net.ErrClosed,
}

// classifyError turns whatever a daemon call returned into the typed Error the
// rest of the agent switches on. An error this package already built is passed
// through rather than wrapped a second time, and the cause is never a request
// payload.
func classifyError(verb Verb, err error) *Error {
	if err == nil {
		return nil
	}
	var typed *Error
	if errors.As(err, &typed) {
		return typed
	}
	if isDaemonUnreachable(err) {
		return &Error{
			Code: CodeRuntimeUnavailable,
			Verb: verb,
			Err:  fmt.Errorf("%w: %w", ErrRuntimeUnavailable, err),
		}
	}
	return &Error{Code: CodeDaemonError, Verb: verb, Err: err}
}

// isDaemonUnreachable reports whether err says the daemon could not be reached
// at all, as opposed to having answered with a refusal.
//
// A cancelled or expired context is the caller giving up, not a missing daemon,
// and is checked ahead of the network errors: an HTTP client wraps
// context.Canceled inside a *url.Error, which would otherwise read as an
// unreachable runtime. Everything else that names the socket as absent, refused,
// reset or unreadable — the SDK's own connection-failure error, one of the
// syscall sentinels, or a network operation's own error — is unavailability.
func isDaemonUnreachable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrRuntimeUnavailable) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// The SDK replaces a transport failure with its own "cannot connect" error on
	// several paths — a refused connection, a timeout, a socket it may not open —
	// and drops the syscall error underneath while it does. Its classifier is
	// therefore the authoritative check for those, and it is only a predicate:
	// nothing is dialled to ask.
	if client.IsErrConnectionFailed(err) {
		return true
	}
	for _, target := range unreachableTargets {
		if errors.Is(err, target) {
			return true
		}
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var urlErr *url.Error
	return errors.As(err, &urlErr)
}

// ---------------------------------------------------------------------------
// Translating daemon payloads into this package's types
// ---------------------------------------------------------------------------

// digestPattern is the exact shape of a sha256 digest. It is compiled once:
// every container this file reports and every pull it completes is checked
// against it.
var digestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

// validDigest reports whether value is a sha256 digest of the right length.
func validDigest(value string) bool { return digestPattern.MatchString(value) }

// containerFromSummary maps one item of a container list to this package's
// Container.
func containerFromSummary(item container.Summary) Container {
	var manifestDigest string
	if item.ImageManifestDescriptor != nil {
		manifestDigest = item.ImageManifestDescriptor.Digest.String()
	}
	value := Container{
		ID:             item.ID,
		Name:           containerName(item.Names, item.ID),
		Image:          item.Image,
		ImageDigest:    imageDigest(manifestDigest, item.ImageID),
		State:          string(item.State),
		Status:         item.Status,
		ComposeProject: item.Labels[composeProjectLabel],
		Ports:          portsFromSummary(item.Ports),
		Labels:         copyLabels(item.Labels),
	}
	if item.Created > 0 {
		value.Created = time.Unix(item.Created, 0).UTC()
	}
	return value
}

// inspectResult is what one inspect answers: the detail this package returns,
// and the one further fact Logs needs from the daemon — whether the container
// has a TTY, which decides whether its log stream carries frame headers.
type inspectResult struct {
	detail ContainerDetail
	tty    bool
}

// inspectFromResponse maps a daemon inspect response to this package's types.
func inspectFromResponse(resp container.InspectResponse) inspectResult {
	var (
		image  string
		labels map[string]string
		tty    bool
	)
	if resp.Config != nil {
		image = resp.Config.Image
		labels = resp.Config.Labels
		tty = resp.Config.Tty
	}
	if image == "" {
		image = resp.Image
	}
	var manifestDigest string
	if resp.ImageManifestDescriptor != nil {
		manifestDigest = resp.ImageManifestDescriptor.Digest.String()
	}

	detail := ContainerDetail{
		Container: Container{
			ID:             resp.ID,
			Name:           containerName([]string{resp.Name}, resp.ID),
			Image:          image,
			ImageDigest:    imageDigest(manifestDigest, resp.Image),
			ComposeProject: labels[composeProjectLabel],
			Ports:          inspectPorts(resp.NetworkSettings),
			Labels:         copyLabels(labels),
			Created:        parseDaemonTime(resp.Created),
		},
		RestartCount: resp.RestartCount,
	}
	if state := resp.State; state != nil {
		detail.State = string(state.Status)
		detail.PID = state.Pid
		detail.ExitCode = state.ExitCode
		detail.StartedAt = parseDaemonTime(state.StartedAt)
		detail.FinishedAt = parseDaemonTime(state.FinishedAt)
		if state.Health != nil {
			detail.Health = string(state.Health.Status)
		}
	}
	return inspectResult{detail: detail, tty: tty}
}

// containerName is a container's primary name without the leading slash the
// daemon prefixes, falling back to the short id when the daemon reported no
// name at all, so every row of the inventory has something to show.
func containerName(names []string, id string) string {
	for _, name := range names {
		if trimmed := strings.TrimPrefix(name, "/"); trimmed != "" {
			return trimmed
		}
	}
	return shortID(id)
}

// shortID is the 12-character id form the daemon and the docker CLI show.
func shortID(id string) string {
	const shortIDLength = 12
	if len(id) <= shortIDLength {
		return id
	}
	return id[:shortIDLength]
}

// copyLabels returns a container's labels as this package's own map. A copy, not
// an alias: the SDK's map belongs to the response, and the report that carries
// these labels is serialised later.
//
// A container with no labels gets an empty map rather than nil. Both Container
// and this field reach the control plane as JSON, where a nil map is written as
// null and app.schemas.agent.ContainerInfo types labels as a dict — a null
// fails validation of the whole listing, not just that one field.
func copyLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for key, value := range labels {
		out[key] = value
	}
	return out
}

// imageDigest picks the digest this file reports for a container's image.
//
// The daemon reports RepoDigests on its image payloads (image.InspectResponse
// and image.Summary), and those are reachable only through ImageInspect and
// ImageList — an eighth and ninth daemon call the closed verb set refuses. What
// a container payload does carry is the manifest descriptor the daemon resolved
// the image to, whose digest is the same sha256 content digest, and ImageID, the
// daemon's local image id. The descriptor wins; a value that is neither leaves
// the field empty rather than inventing one, and nothing is fetched to fill it.
func imageDigest(manifestDigest, imageID string) string {
	if validDigest(manifestDigest) {
		return manifestDigest
	}
	if validDigest(imageID) {
		return imageID
	}
	return ""
}

// portsFromSummary maps a list item's ports. A container that exposes and
// publishes none gets an empty slice rather than nil, for the reason copyLabels
// gives: a nil slice marshals as null and ContainerInfo types ports as a list.
func portsFromSummary(ports []container.PortSummary) []Port {
	out := make([]Port, 0, len(ports))
	for _, p := range ports {
		out = append(out, Port{
			Private: p.PrivatePort,
			Public:  p.PublicPort,
			Type:    p.Type,
			IP:      addrString(p.IP),
		})
	}
	sortPorts(out)
	return out
}

// inspectPorts maps an inspect response's port bindings: one Port per binding,
// and one Port with no public side for a port that is exposed but not published.
// A response with no network settings or no bindings answers an empty slice
// rather than nil, for the JSON reason portsFromSummary states.
func inspectPorts(settings *container.NetworkSettings) []Port {
	if settings == nil || len(settings.Ports) == 0 {
		return []Port{}
	}
	out := make([]Port, 0, len(settings.Ports))
	for port, bindings := range settings.Ports {
		if !port.IsValid() {
			continue
		}
		if len(bindings) == 0 {
			out = append(out, Port{Private: port.Num(), Type: string(port.Proto())})
			continue
		}
		for _, binding := range bindings {
			public, err := strconv.ParseUint(binding.HostPort, 10, 16)
			if err != nil {
				// A binding with no numeric host port is still a real binding:
				// the container side is reported and the host side stays zero.
				public = 0
			}
			out = append(out, Port{
				Private: port.Num(),
				Public:  uint16(public),
				Type:    string(port.Proto()),
				IP:      addrString(binding.HostIP),
			})
		}
	}
	sortPorts(out)
	return out
}

// addrString renders an address the daemon reported, and "" when it named none:
// netip.Addr's zero value stringifies to "invalid IP", which is not an address a
// report should carry.
func addrString(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	return addr.String()
}

// sortPorts orders ports so two snapshots of an unchanged host compare equal:
// the daemon's own order is its business, and an inspect's is a map iteration.
func sortPorts(ports []Port) {
	slices.SortFunc(ports, func(a, b Port) int {
		if c := cmp.Compare(a.Private, b.Private); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Public, b.Public); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Type, b.Type); c != 0 {
			return c
		}
		return cmp.Compare(a.IP, b.IP)
	})
}

// parseDaemonTime reads one of the RFC 3339 timestamps the daemon writes. A
// value that is empty or that this agent cannot parse becomes the zero time: the
// state a container is in matters more than the precision of a field the daemon
// may have formatted differently, and a report must not fail over it.
func parseDaemonTime(value string) time.Time {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

// ---------------------------------------------------------------------------
// The seven daemon calls
//
// Each begins with the verb gate: a call is reachable only while its verb is in
// allowlist.go's closed set, so removing a verb there disables the call rather
// than leaving it reachable. That is belt and braces over the call sites
// themselves, and client_test.go proves it by taking each verb away in turn.
// ---------------------------------------------------------------------------

// List returns a host's containers, running and stopped.
//
// All is always true and is not a parameter: plan 0.1.2 requires stopped
// containers in the inventory, because an operator needs to see what stopped, so
// there is no way to ask this method for the running ones alone.
//
// The host's label filter goes to the daemon as a query filter and is then
// applied again in memory: a daemon is not obliged to honour every filter it is
// given, and the in-memory check is the one that holds the boundary.
func (c *Client) List(ctx context.Context) ([]Container, error) {
	if !AllowedVerb(string(VerbContainerList)) {
		return nil, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerList}
	}
	// client.Filters's zero value is a nil map that Add writes to, so it has to
	// be made before anything can be added to it.
	filters := client.Filters{}
	if pairs := c.policy.LabelFilters(); len(pairs) > 0 {
		filters = filters.Add("label", pairs...)
	}
	if err := c.preflight(VerbContainerList); err != nil {
		return nil, err
	}

	result, err := c.cli.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: filters})
	if err != nil {
		return nil, classifyError(VerbContainerList, err)
	}

	out := make([]Container, 0, len(result.Items))
	for _, item := range result.Items {
		value := containerFromSummary(item)
		if !c.policy.Match(value.Labels) {
			continue
		}
		out = append(out, value)
	}
	slices.SortFunc(out, func(a, b Container) int {
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Inspect returns one container's detail.
//
// The container must be inside the host's label filter, so an inspect can never
// reveal a container this agent may not see.
func (c *Client) Inspect(ctx context.Context, id string) (ContainerDetail, error) {
	if !AllowedVerb(string(VerbContainerInspect)) {
		return ContainerDetail{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerInspect}
	}
	result, err := c.inspect(ctx, id)
	if err != nil {
		return ContainerDetail{}, err
	}
	return result.detail, nil
}

// inspect is the one place the daemon's inspect call is made, and the gate
// stands in front of it for the callers that arrive through another verb:
// removing ContainerInspect from allowlist.go has to disable every inspect, not
// only the exported one.
//
// A blank id is refused before the daemon is asked. It is a caller's bug rather
// than a policy refusal — hence CodeDaemonError — but it must never reach the
// daemon as "", which some daemons read as "the first container".
func (c *Client) inspect(ctx context.Context, id string) (inspectResult, error) {
	if !AllowedVerb(string(VerbContainerInspect)) {
		return inspectResult{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerInspect}
	}
	if strings.TrimSpace(id) == "" {
		return inspectResult{}, &Error{
			Code: CodeDaemonError,
			Verb: VerbContainerInspect,
			Err:  errors.New("empty container id"),
		}
	}
	if err := c.preflight(VerbContainerInspect); err != nil {
		return inspectResult{}, err
	}

	response, err := c.cli.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		return inspectResult{}, classifyError(VerbContainerInspect, err)
	}
	result := inspectFromResponse(response.Container)
	if !c.policy.Match(result.detail.Labels) {
		return inspectResult{}, &Error{
			Code: CodeVerbNotAllowed,
			Verb: VerbContainerInspect,
			Err:  errors.New("container is outside the configured container label filter"),
		}
	}
	return result, nil
}

// Logs opens a container's log stream.
//
// The order is fixed: the gate, an inspect, then the daemon call. The inspect is
// what enforces the label filter and what says whether the stream will carry
// frame headers (a TTY container's is raw text), instead of guessing the format
// from the first bytes that arrive.
func (c *Client) Logs(ctx context.Context, id string, opts LogOptions) (*LogStream, error) {
	if !AllowedVerb(string(VerbContainerLogs)) {
		return nil, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerLogs}
	}
	// The inspect is also the preflight: it looked for the socket before it
	// dialled, so an absent daemon has already been answered for.
	inspected, err := c.inspect(ctx, id)
	if err != nil {
		return nil, err
	}

	options := client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     opts.Follow,
		Timestamps: opts.Timestamps,
		Tail:       opts.Tail,
	}
	if !opts.Since.IsZero() {
		// The daemon reads since as a Unix time in seconds.
		options.Since = strconv.FormatInt(opts.Since.Unix(), 10)
	}

	body, err := c.cli.ContainerLogs(ctx, id, options)
	if err != nil {
		return nil, classifyError(VerbContainerLogs, err)
	}
	return newLogStream(body, inspected.tty, opts.Timestamps), nil
}

// Start starts one container and returns the state it ends in.
//
// The container is inspected first, so the label filter and its existence are
// settled before the daemon is asked to change anything, and it is inspected
// again afterwards: the returned Container is what the dashboard shows and what
// the audit row records.
func (c *Client) Start(ctx context.Context, id string) (Container, error) {
	if !AllowedVerb(string(VerbContainerStart)) {
		return Container{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerStart}
	}
	if _, err := c.inspect(ctx, id); err != nil {
		return Container{}, err
	}

	if _, err := c.cli.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		return Container{}, classifyError(VerbContainerStart, err)
	}
	return c.containerAfterAction(ctx, id)
}

// Stop stops one container and returns the state it ends in.
//
// The daemon is given stopTimeoutSeconds to stop it gracefully, after which it
// sends SIGKILL. Whether stopping a container that is already stopped is an
// error is the daemon's decision: its answer is passed through rather than
// pre-judged here.
func (c *Client) Stop(ctx context.Context, id string) (Container, error) {
	if !AllowedVerb(string(VerbContainerStop)) {
		return Container{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerStop}
	}
	if _, err := c.inspect(ctx, id); err != nil {
		return Container{}, err
	}

	timeout := stopTimeoutSeconds
	if _, err := c.cli.ContainerStop(ctx, id, client.ContainerStopOptions{Timeout: &timeout}); err != nil {
		return Container{}, classifyError(VerbContainerStop, err)
	}
	return c.containerAfterAction(ctx, id)
}

// Restart restarts one container and returns the state it ends in. Like Stop it
// gives the container stopTimeoutSeconds before SIGKILL.
func (c *Client) Restart(ctx context.Context, id string) (Container, error) {
	if !AllowedVerb(string(VerbContainerRestart)) {
		return Container{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbContainerRestart}
	}
	if _, err := c.inspect(ctx, id); err != nil {
		return Container{}, err
	}

	timeout := stopTimeoutSeconds
	if _, err := c.cli.ContainerRestart(ctx, id, client.ContainerRestartOptions{Timeout: &timeout}); err != nil {
		return Container{}, classifyError(VerbContainerRestart, err)
	}
	return c.containerAfterAction(ctx, id)
}

// containerAfterAction re-reads a container after a lifecycle call, to return
// the state the action left behind. An error from this step names
// ContainerInspect: the action succeeded and it is the re-read that failed, which
// is what the operator needs to be told.
func (c *Client) containerAfterAction(ctx context.Context, id string) (Container, error) {
	result, err := c.inspect(ctx, id)
	if err != nil {
		return Container{}, err
	}
	return result.detail.Container, nil
}

// Pull pulls an image reference, calling progress for each message the daemon
// streams back as it goes.
//
// The reference is validated against the host's policy before anything else
// happens — before the preflight and before the daemon is touched — so a refused
// reference never reaches a daemon and never causes a dial. The refusal wraps the
// policy's own sentinel, so errors.Is(err, ErrInvalidReference) still finds it
// through this package's Error.
//
// progress may be nil. It is called on the calling goroutine, in the order the
// daemon sent the messages.
func (c *Client) Pull(ctx context.Context, reference string, progress func(PullProgress)) (PullResult, error) {
	if !AllowedVerb(string(VerbImagePull)) {
		return PullResult{}, &Error{Code: CodeVerbNotAllowed, Verb: VerbImagePull}
	}
	if err := c.policy.ValidateImage(reference); err != nil {
		return PullResult{}, &Error{Code: CodeInvalidReference, Verb: VerbImagePull, Err: err}
	}
	if err := c.preflight(VerbImagePull); err != nil {
		return PullResult{}, err
	}

	response, err := c.cli.ImagePull(ctx, reference, client.ImagePullOptions{})
	if err != nil {
		return PullResult{}, classifyError(VerbImagePull, err)
	}
	// Closing after a complete read has nothing left to report: a close error
	// there would be a transport fault the read has already returned.
	defer func() { _ = response.Close() }()

	digest, err := decodePullStream(response, progress)
	if err != nil {
		return PullResult{}, classifyError(VerbImagePull, err)
	}
	return PullResult{Reference: reference, Digest: digest}, nil
}

// ---------------------------------------------------------------------------
// Container logs: the stream and its demultiplexer
// ---------------------------------------------------------------------------

// LogStream is a container's log output as whole lines.
//
// A non-TTY container's log stream is multiplexed. Every chunk of output is
// preceded by an 8-byte header (plan 0.3.3) — one stream-type byte (1 stdout,
// 2 stderr, 3 stdin), three reserved zero bytes, then the payload length as a
// big-endian uint32 — and the header is followed by exactly that many bytes. The
// daemon breaks its frames wherever its own buffer filled, which is rarely a
// line boundary, so this type owns the demultiplexer and hands its caller whole
// lines per stream rather than fragments.
//
// api/pkg/stdcopy in the Docker module does the same job for headers of this
// shape. It is not used here because the framing has to be exercisable without a
// daemon: the demultiplexer below reads from any io.Reader, so a test can split
// a header across two reads or corrupt one and see what happens.
//
// A LogStream reads ahead on one goroutine — one per active stream, which is the
// bound plan 0.2.2 sets — so Next honours its context instead of waiting for the
// daemon to say something. A slow caller stops that goroutine at the delivery
// queue, which is the backpressure the pause and resume frames of plan 0.4.5
// exist to create.
//
// Next is called by one goroutine at a time. Close may be called from any, and
// more than once.
type LogStream struct {
	deliver  chan logBatch
	quit     chan struct{}
	finished chan struct{}
	body     io.ReadCloser

	closeOnce sync.Once
	closeErr  error

	// pending and terminal belong to the goroutine calling Next.
	pending  []LogLine
	terminal error
}

// logBatch is one delivery: the lines a read completed, or the error that ended
// the stream.
type logBatch struct {
	lines []LogLine
	err   error
}

// newLogStream wraps a daemon log response. tty says the stream carries no
// headers, and timestamps says the daemon prefixed each line with its own time.
func newLogStream(body io.ReadCloser, tty, timestamps bool) *LogStream {
	stream := &LogStream{
		deliver:  make(chan logBatch, logDeliverQueue),
		quit:     make(chan struct{}),
		finished: make(chan struct{}),
		body:     body,
	}
	go stream.pump(tty, timestamps)
	return stream
}

// pump reads the daemon's stream, demultiplexes it and queues whole lines until
// the stream ends or the caller closes it. It is the only goroutine that reads
// the body and the only one that sends on, or closes, deliver.
func (s *LogStream) pump(tty, timestamps bool) {
	defer close(s.finished)
	defer close(s.deliver)

	demux := newLogDemuxer(tty, timestamps)
	buffer := make([]byte, logReadChunkBytes)
	for {
		n, readErr := s.body.Read(buffer)
		if n > 0 {
			lines, feedErr := demux.feed(buffer[:n])
			if !s.send(logBatch{lines: lines}) {
				return
			}
			if feedErr != nil {
				s.send(logBatch{err: feedErr})
				return
			}
		}
		if readErr == nil {
			continue
		}
		if errors.Is(readErr, io.EOF) {
			tail, flushErr := demux.flush()
			if !s.send(logBatch{lines: tail}) {
				return
			}
			if flushErr != nil {
				s.send(logBatch{err: flushErr})
			}
			return
		}
		s.send(logBatch{err: streamReadError(readErr)})
		return
	}
}

// send queues one batch, reporting false when the stream was closed and the pump
// should stop. An empty batch is not worth a queue slot. A closed stream is
// checked ahead of the send, so a read that failed because the caller closed the
// stream is not queued as if the daemon had failed.
func (s *LogStream) send(batch logBatch) bool {
	if len(batch.lines) == 0 && batch.err == nil {
		return true
	}
	select {
	case <-s.quit:
		return false
	default:
	}
	select {
	case s.deliver <- batch:
		return true
	case <-s.quit:
		return false
	}
}

// streamReadError classifies an error that ended a stream read. A log stream is
// always a ContainerLogs stream, so that is the verb the error names.
func streamReadError(err error) *Error {
	if isDaemonUnreachable(err) {
		return &Error{
			Code: CodeRuntimeUnavailable,
			Verb: VerbContainerLogs,
			Err:  fmt.Errorf("%w: %w", ErrRuntimeUnavailable, err),
		}
	}
	return &Error{Code: CodeDaemonError, Verb: VerbContainerLogs, Err: err}
}

// Next returns the next whole line.
//
// It returns io.EOF once the stream has ended cleanly and a *Error when it ended
// badly. Lines decoded before a failure are returned first, so nothing the
// daemon sent is lost behind an error. A context that is done while the stream
// has nothing to give returns the context's error rather than waiting: the
// stream stays open and can be read again, and the caller is expected to Close
// it. Once Close has been called the stream is over and Next reports io.EOF.
func (s *LogStream) Next(ctx context.Context) (LogLine, error) {
	for {
		select {
		case <-s.quit:
			return LogLine{}, io.EOF
		default:
		}
		if len(s.pending) > 0 {
			line := s.pending[0]
			s.pending[0] = LogLine{}
			s.pending = s.pending[1:]
			return line, nil
		}
		if s.terminal != nil {
			return LogLine{}, s.terminal
		}
		select {
		case batch, ok := <-s.deliver:
			if !ok {
				s.terminal = io.EOF
				continue
			}
			if batch.err != nil {
				s.terminal = batch.err
			}
			s.pending = batch.lines
		case <-ctx.Done():
			return LogLine{}, ctx.Err()
		}
	}
}

// Close ends the stream: it stops the reader goroutine, closes the daemon
// connection — which is what unblocks a read the daemon never answered — and
// waits for the goroutine to exit, so no goroutine outlives a closed stream. A
// stream closed twice reports the first close's error both times.
func (s *LogStream) Close() error {
	s.closeOnce.Do(func() {
		close(s.quit)
		s.closeErr = s.body.Close()
	})
	<-s.finished
	return s.closeErr
}

// logDemuxer turns a daemon log byte stream into whole lines.
//
// It holds no goroutine and no lock: the pump goroutine owns it. Its state is
// the header being filled, the payload still to come in the current frame, and
// one carry buffer per stream — that stream's last, unterminated line.
type logDemuxer struct {
	tty        bool
	timestamps bool

	header     [frameHeaderSize]byte
	headerFill int
	remaining  int
	stream     Stream

	// carry holds the unterminated tail of stdout (index 0) and stderr (index 1).
	carry [2][]byte
}

// newLogDemuxer builds a demultiplexer for one stream.
func newLogDemuxer(tty, timestamps bool) *logDemuxer {
	return &logDemuxer{tty: tty, timestamps: timestamps}
}

// feed consumes as much of chunk as completes frames and lines, returning the
// lines it completed. A header, a payload or a line may span chunks: the rest is
// kept for the next call, so a read boundary cannot split or duplicate output.
func (d *logDemuxer) feed(chunk []byte) ([]LogLine, error) {
	if len(chunk) == 0 {
		return nil, nil
	}
	if d.tty {
		// A TTY container's log stream has no headers: it is the container's
		// terminal, and everything written to it is stdout.
		return d.appendPayload(StreamStdout, chunk), nil
	}

	var out []LogLine
	for len(chunk) > 0 {
		if d.remaining > 0 {
			size := min(len(chunk), d.remaining)
			out = append(out, d.appendPayload(d.stream, chunk[:size])...)
			chunk = chunk[size:]
			d.remaining -= size
			continue
		}
		if d.headerFill < frameHeaderSize {
			size := min(len(chunk), frameHeaderSize-d.headerFill)
			copy(d.header[d.headerFill:], chunk[:size])
			d.headerFill += size
			chunk = chunk[size:]
			if d.headerFill < frameHeaderSize {
				return out, nil
			}
			stream, length, err := parseFrameHeader(d.header)
			if err != nil {
				return out, err
			}
			d.headerFill = 0
			d.stream = stream
			d.remaining = length
		}
	}
	return out, nil
}

// flush emits what each stream still holds when the stream ends: a last line the
// container wrote without a newline. A header or payload that never completed is
// reported as a truncated stream after those lines, because a clean end of a
// daemon log stream always lands on a frame boundary.
func (d *logDemuxer) flush() ([]LogLine, error) {
	var out []LogLine
	for index := range d.carry {
		if len(d.carry[index]) == 0 {
			continue
		}
		stream := StreamStdout
		if index == streamIndex(StreamStderr) {
			stream = StreamStderr
		}
		out = append(out, d.line(stream, d.carry[index]))
		d.carry[index] = nil
	}
	switch {
	case d.remaining > 0:
		return out, corruptLogStream(fmt.Sprintf("log stream ended %d bytes short of a frame", d.remaining))
	case d.headerFill > 0:
		return out, corruptLogStream(fmt.Sprintf("log stream ended inside a frame header (%d of %d bytes)", d.headerFill, frameHeaderSize))
	default:
		return out, nil
	}
}

// appendPayload adds payload to a stream's carry buffer and returns the lines it
// completed. A partial line longer than maxLogLineBytes is emitted in
// ceiling-sized pieces instead of being held: one container printing a megabyte
// without a newline must not be able to grow the agent's memory.
func (d *logDemuxer) appendPayload(stream Stream, payload []byte) []LogLine {
	if len(payload) == 0 {
		return nil
	}
	index := streamIndex(stream)
	buffer := append(d.carry[index], payload...)
	var out []LogLine
	for {
		newline := bytes.IndexByte(buffer, '\n')
		switch {
		case newline >= 0:
			out = append(out, d.line(stream, buffer[:newline]))
			buffer = buffer[newline+1:]
		case len(buffer) >= maxLogLineBytes:
			out = append(out, d.line(stream, buffer[:maxLogLineBytes]))
			buffer = buffer[maxLogLineBytes:]
		default:
			d.carry[index] = buffer
			return out
		}
	}
}

// line builds a LogLine from a line's bytes: without its terminator, without a
// trailing carriage return, and — when timestamps were asked for — with the
// daemon's RFC 3339 prefix moved into At and out of the text.
func (d *logDemuxer) line(stream Stream, raw []byte) LogLine {
	text := strings.TrimSuffix(string(raw), "\r")
	out := LogLine{Stream: stream, Text: text}
	if d.timestamps {
		if at, rest, ok := splitLogTimestamp(text); ok {
			out.At = at
			out.Text = rest
		}
	}
	return out
}

// parseFrameHeader reads one 8-byte frame header: the stream type, the reserved
// zeros and the payload length. Anything else is a corrupt stream and is refused
// before a byte of payload is allocated.
func parseFrameHeader(header [frameHeaderSize]byte) (Stream, int, error) {
	var stream Stream
	switch header[0] {
	case frameStreamStdout:
		stream = StreamStdout
	case frameStreamStderr:
		stream = StreamStderr
	default:
		return 0, 0, corruptLogStream(fmt.Sprintf("frame header names stream type %d, want 1 (stdout) or 2 (stderr)", header[0]))
	}
	if header[1] != 0 || header[2] != 0 || header[3] != 0 {
		return 0, 0, corruptLogStream(fmt.Sprintf("frame header carries non-zero reserved bytes %d %d %d", header[1], header[2], header[3]))
	}
	length := binary.BigEndian.Uint32(header[4:8])
	if uint64(length) > maxLogFrameBytes {
		return 0, 0, corruptLogStream(fmt.Sprintf("frame length %d exceeds the %d-byte ceiling", length, maxLogFrameBytes))
	}
	return stream, int(length), nil
}

// corruptLogStream is the error for a log stream whose framing cannot be
// trusted. It names the defect and never the payload: bytes the daemon sent are
// not something to copy into an error that may reach a log line.
func corruptLogStream(detail string) *Error {
	return &Error{
		Code: CodeDaemonError,
		Verb: VerbContainerLogs,
		Err:  errors.New("corrupt log stream: " + detail),
	}
}

// streamIndex maps a stream to its carry buffer.
func streamIndex(stream Stream) int {
	if stream == StreamStderr {
		return 1
	}
	return 0
}

// splitLogTimestamp splits the RFC 3339 timestamp the daemon prepends when
// timestamps are requested off a log line. A line whose prefix is not a
// timestamp is returned whole, so a container printing dates of its own is not
// misread.
func splitLogTimestamp(line string) (time.Time, string, bool) {
	stamp, rest, found := strings.Cut(line, " ")
	if !found {
		return time.Time{}, line, false
	}
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return time.Time{}, line, false
	}
	return at, rest, true
}

// ---------------------------------------------------------------------------
// The pull progress stream
// ---------------------------------------------------------------------------

// pullDigestPattern finds a digest in a pull status line. Docker reports the
// resolved digest either in an aux field or as a "Digest: sha256:…" status, and
// both forms are accepted. What the pattern matches is constrained to 64
// lower-case hex digits, so nothing wider can slip through it.
var pullDigestPattern = regexp.MustCompile(`(?i)digest:\s*(sha256:[a-f0-9]{64})`)

// pullMessage is what one line of the daemon's pull stream may carry. Every
// field is optional: a progress line, an aux-only line and an error line are all
// messages of this one shape, and the decoder ignores fields it does not know.
type pullMessage struct {
	Status      string `json:"status"`
	ID          string `json:"id"`
	Progress    string `json:"progress"`
	Error       string `json:"error"`
	ErrorDetail *struct {
		Message string `json:"message"`
	} `json:"errorDetail"`
	Aux *struct {
		Digest string `json:"digest"`
		ID     string `json:"ID"`
	} `json:"aux"`
}

// failure returns the daemon's error text when the message reports one.
func (m pullMessage) failure() string {
	if m.ErrorDetail != nil && m.ErrorDetail.Message != "" {
		return m.ErrorDetail.Message
	}
	return m.Error
}

// decodePullStream reads the newline-delimited JSON the daemon answers a pull
// with, calls progress for every message that carries one, and returns the
// digest the daemon resolved the reference to.
//
// A line that is not JSON, or is JSON of another shape, is skipped: the daemon's
// stream mixes progress with messages whose shape changes between releases, and a
// pull that is still making progress must not be abandoned over one unreadable
// line. A message that reports an error is different — the daemon has said the
// pull failed — and it ends the pull with that message.
//
// The digest comes from the last message carrying aux.digest, else the last
// carrying aux.ID, else the last "Digest: sha256:…" status line, else it is
// empty. It is never invented and never fetched with a second call.
func decodePullStream(body io.Reader, progress func(PullProgress)) (string, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 4096), maxPullLineBytes)

	var auxDigest, auxID, statusDigest string
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var message pullMessage
		if err := json.Unmarshal(line, &message); err != nil {
			continue
		}
		if detail := message.failure(); detail != "" {
			return "", &Error{
				Code: CodeDaemonError,
				Verb: VerbImagePull,
				Err:  fmt.Errorf("the daemon refused the pull: %s", detail),
			}
		}
		if progress != nil && (message.Status != "" || message.ID != "" || message.Progress != "") {
			progress(PullProgress{Status: message.Status, ID: message.ID, Progress: message.Progress})
		}
		if message.Aux != nil {
			if validDigest(message.Aux.Digest) {
				auxDigest = message.Aux.Digest
			}
			if validDigest(message.Aux.ID) {
				auxID = message.Aux.ID
			}
		}
		if match := pullDigestPattern.FindStringSubmatch(message.Status); match != nil {
			statusDigest = match[1]
		}
	}
	if err := scanner.Err(); err != nil {
		return "", fmt.Errorf("reading the pull stream: %w", err)
	}
	switch {
	case auxDigest != "":
		return auxDigest, nil
	case auxID != "":
		return auxID, nil
	default:
		return statusDigest, nil
	}
}
