// Docker operations: the allowlisted container and image calls an operator
// reaches from the dashboard through the control channel (plan 0.4.3 feature 3).
//
// The daemon socket is root-equivalent, so this file exists to keep the control
// plane's reach into it narrow rather than wide. Four rules do that, and each is
// enforced here rather than trusted to a caller:
//
//   - Seven verbs and no others. Every daemon call in this file goes through
//     dockerClient, whose method set is exactly the seven calls
//     agent/internal/docker compiles: list, inspect, logs, start, stop, restart
//     and image pull. There is no code path here to create, exec, attach,
//     archive, export, copy, update or remove a container, so a compromised
//     control-plane request cannot reach them however it is shaped.
//   - Arguments are validated values, not text. An action names a container id
//     that this host has just listed: resolveID performs a fresh, label-filtered
//     List and accepts only a full id or an unambiguous hexadecimal prefix of at
//     least minContainerIDPrefix characters. Only the resolved full id reaches
//     the client; the caller's own string never does.
//   - The image policy runs before the daemon does. Pull validates the reference
//     against the host's allowlist and refuses with invalid_reference without
//     touching the socket, so a malformed reference costs no daemon call and no
//     echo of itself travels anywhere (plan 0.4.3).
//   - container_label_filter applies to every read and every action, not only to
//     the inventory. On the simulated hosts three agents share one outer daemon,
//     and the filter is what stands in for the per-host daemon a real deployment
//     has; filtering only the list would let an operator's action reach another
//     host's container by naming its id (plan 0.10.1).
//
// A host may have no Docker at all, and that is a normal condition rather than a
// fatal one (plan 0.3.3). Construction does not fail because a socket is
// missing, Available reports what a socket probe sees, and every method answers
// runtime_unavailable when there is no daemon to answer for it — so the
// dashboard renders "runtime unavailable" instead of an empty panel and the
// host's other monitoring carries on.
//
// Nothing here builds a command, interpolates a path or starts a process: no
// os/exec, no shell, and no filesystem path derived from a request. Read-only
// list and inspect are high-frequency and are not audited; the audit rows for
// start, stop, restart and pull are the backend's, written from the action
// result (plan 0.4.3). No audit file is kept on the host.
//
// There is deliberately no cached container list. Plan 0.4.3 requires the fresh
// List before every id-taking operation, and a cached snapshot would let an id
// that has since stopped existing resolve to a container the daemon no longer
// has.
package channel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
)

// Stable channel error codes for a Docker failure. They sit beside the Code* set
// in frames.go, which names this file as the owner of these four, and a code
// keeps its value across releases because the control plane relays it to the
// dashboard.
const (
	// CodeRuntimeUnavailable means the host has no usable Docker daemon: no
	// socket, a refused connection, or a policy that could not be built. The
	// dashboard shows "runtime unavailable" for the container surface and the
	// rest of the host's monitoring is unaffected (plan 0.3.3).
	CodeRuntimeUnavailable = "runtime_unavailable"

	// CodeUnknownContainer means the request named a container this host has not
	// listed: an id that is absent, a prefix that matches none or more than one,
	// or a container outside the configured label filter.
	CodeUnknownContainer = "unknown_container"

	// CodeInvalidReference means the image policy refused the reference, or no
	// policy was configured to admit it. The daemon was never asked.
	CodeInvalidReference = "invalid_reference"

	// CodeDaemonError means the daemon answered, and the answer was an error.
	CodeDaemonError = "daemon_error"
)

// minContainerIDPrefix is the shortest hexadecimal prefix resolveID accepts: the
// twelve characters docker's own CLI prints as a short id. A shorter prefix is a
// guess that could match several containers on a busy host, and refusing it
// costs an operator one more character instead of an action taken against the
// wrong container.
const minContainerIDPrefix = 12

// maxLogErrorBytes is the longest error text a record from this file carries, in
// bytes. The cause inside a daemon error is the one field on these records whose
// length the daemon decides, so it is bounded here rather than left to the
// handler: a container reporting a megabyte-long failure would otherwise bury
// the verb, the container id and the line count the record exists to carry. A
// host-side log is read by an operator, not parsed, and 256 bytes hold a
// daemon's stated reason in full (plan 0.14.1: a limit states what it protects).
const maxLogErrorBytes = 256

// logErrorEllipsis ends an error text that errString cut at maxLogErrorBytes, so
// a clipped cause reads as clipped rather than as the daemon's whole sentence.
const logErrorEllipsis = "…"

// DockerError is a container-operation failure the channel itself produced,
// carrying the stable error code the router answers a failed docker.* frame
// with. The codes it carries are the ones agent/internal/docker does not own:
// unknown_container, which only a List on this host can decide, and cancelled,
// which is the caller giving up rather than the daemon failing.
//
// Message explains the failure for the agent's own log line and stays on the
// host (see FrameError): only Code travels to the control plane where it becomes
// the dashboard's error code. Neither field ever holds a request payload.
type DockerError struct {
	// Code is one of the stable channel error codes, never a free-form message.
	Code string
	// Message explains the failure for the agent's log line.
	Message string
	// Err is the cause, wrapped so errors.Is and errors.As reach it.
	Err error
}

// Error renders the code, the explanation and the cause on one line.
func (e *DockerError) Error() string {
	switch {
	case e == nil:
		return "<nil>"
	case e.Message == "" && e.Err == nil:
		return "docker error: " + e.Code
	case e.Err == nil:
		return fmt.Sprintf("docker error %s: %s", e.Code, e.Message)
	case e.Message == "":
		return fmt.Sprintf("docker error %s: %v", e.Code, e.Err)
	default:
		return fmt.Sprintf("docker error %s: %s: %v", e.Code, e.Message, e.Err)
	}
}

// Unwrap exposes the cause so errors.Is and errors.As see through this type.
func (e *DockerError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// dockerLogStream is the part of *docker.LogStream this file consumes: whole
// lines out of a running container, and a close that ends the stream. Naming it
// as an interface is what lets a test drive Logs with lines it scripts itself,
// without a daemon and without the demultiplexer.
//
// Next is called by one goroutine at a time, which is the goroutine running
// DockerOperator.Logs; Close may be called from any.
type dockerLogStream interface {
	Next(ctx context.Context) (docker.LogLine, error)
	Close() error
}

// dockerClient is the narrow seam DockerOperator depends on, and the whole of
// this agent's power over a daemon: seven methods and no more. It is declared
// here rather than used as a concrete *docker.Client so that the operator can be
// exercised against a fake, and so that the file's verb closure is readable on
// one screen.
//
// Every method is one of the seven daemon calls plan 0.4.3 enumerates. Adding a
// method here would widen the privilege boundary of every host the agent runs
// on, so it is a reviewed change alongside agent/internal/docker.
type dockerClient interface {
	// List returns this host's containers, running and stopped, already
	// narrowed by the client's label filter.
	List(ctx context.Context) ([]docker.Container, error)
	// Inspect returns one container's detail.
	Inspect(ctx context.Context, id string) (docker.ContainerDetail, error)
	// Logs opens a container's log stream.
	Logs(ctx context.Context, id string, opts docker.LogOptions) (dockerLogStream, error)
	// Start starts one container.
	Start(ctx context.Context, id string) (docker.Container, error)
	// Stop stops one container.
	Stop(ctx context.Context, id string) (docker.Container, error)
	// Restart restarts one container.
	Restart(ctx context.Context, id string) (docker.Container, error)
	// Pull pulls an image reference, reporting progress as the daemon streams it.
	Pull(ctx context.Context, reference string, progress func(docker.PullProgress)) (docker.PullResult, error)
}

// clientSeam adapts *docker.Client to dockerClient. The one signature that
// differs is Logs: the sibling returns its concrete *docker.LogStream, and Go
// has no covariant returns, so the conversion to dockerLogStream happens here.
// A nil stream beside a nil error is turned into a daemon error rather than
// handed on as a nil interface value a caller would dereference.
type clientSeam struct {
	cli *docker.Client
}

// List implements dockerClient.
func (s clientSeam) List(ctx context.Context) ([]docker.Container, error) {
	return s.cli.List(ctx)
}

// Inspect implements dockerClient.
func (s clientSeam) Inspect(ctx context.Context, id string) (docker.ContainerDetail, error) {
	return s.cli.Inspect(ctx, id)
}

// Logs implements dockerClient.
func (s clientSeam) Logs(ctx context.Context, id string, opts docker.LogOptions) (dockerLogStream, error) {
	stream, err := s.cli.Logs(ctx, id, opts)
	if err != nil {
		return nil, err
	}
	if stream == nil {
		return nil, &docker.Error{
			Code: docker.CodeDaemonError,
			Verb: docker.VerbContainerLogs,
			Err:  errors.New("the daemon returned no log stream"),
		}
	}
	return stream, nil
}

// Start implements dockerClient.
func (s clientSeam) Start(ctx context.Context, id string) (docker.Container, error) {
	return s.cli.Start(ctx, id)
}

// Stop implements dockerClient.
func (s clientSeam) Stop(ctx context.Context, id string) (docker.Container, error) {
	return s.cli.Stop(ctx, id)
}

// Restart implements dockerClient.
func (s clientSeam) Restart(ctx context.Context, id string) (docker.Container, error) {
	return s.cli.Restart(ctx, id)
}

// Pull implements dockerClient.
func (s clientSeam) Pull(
	ctx context.Context,
	reference string,
	progress func(docker.PullProgress),
) (docker.PullResult, error) {
	return s.cli.Pull(ctx, reference, progress)
}

// DockerOperator performs the allowlisted container and image operations on one
// host: the Docker half of the control channel's op surface (plan 0.7.1).
//
// It holds a client seam, the pull and inventory policy, and a logger, and it
// keeps nothing else between calls — no container list, no session, no state —
// so two operators built from the same configuration behave identically and a
// restart of the agent loses nothing. A DockerOperator is safe for concurrent
// use: every field is written once by NewDockerOperator and read-only after.
type DockerOperator struct {
	// client is the seven-verb daemon seam. It is nil when the operator could
	// not be built, which is the state every method answers
	// runtime_unavailable for.
	client dockerClient
	// allow is the pull and inventory policy. Match narrows the inventory on
	// top of what the client already filtered, and ValidateImage decides
	// whether a reference may be pulled. A nil policy refuses every reference.
	allow *docker.Allowlist
	// log records actions, refusals and stream endings. It is never given a
	// token, a request payload or a raw caller-supplied id.
	log *slog.Logger
	// socketPath is the daemon socket the client dials, kept so Available can
	// report what a probe of it sees.
	socketPath string
	// unavailableReason records why construction left this operator without a
	// client, so the runtime_unavailable answer says more than "no".
	unavailableReason string
}

// NewDockerOperator builds the Docker surface for one host from its validated
// configuration: docker.New(cfg) for the client and the host's allowlist for
// the policy.
//
// A daemon that is not there is not a construction failure. docker.New performs
// no I/O, a missing socket surfaces as runtime_unavailable from every call, and
// Available reports it, so an agent on a host with no Docker starts, reports
// metrics and answers container requests with "runtime unavailable" rather than
// exiting (plan 0.3.3).
//
// A configuration whose allowlist cannot be built is a different matter: that
// is a defect in agent.yaml, so the error is returned. The operator is returned
// alongside it with Available false, so a caller that keeps it can still answer
// every docker op with runtime_unavailable instead of a nil dereference. No
// panic, and the error names the layer that refused rather than echoing a value.
//
// ctx is accepted so the constructor has the shape of every other entry point in
// this package; construction performs no daemon call, so it is not consulted.
func NewDockerOperator(ctx context.Context, cfg config.Docker, log *slog.Logger) (*DockerOperator, error) {
	if log == nil {
		log = slog.Default()
	}

	dl, err := cfg.Allowlist()
	if err != nil {
		op := &DockerOperator{log: log, unavailableReason: "the docker configuration is invalid"}
		return op, fmt.Errorf("docker operator: reading the configuration: %w", err)
	}
	allow, err := docker.NewAllowlist(dl)
	if err != nil {
		op := &DockerOperator{log: log, unavailableReason: "the docker policy could not be built"}
		return op, fmt.Errorf("docker operator: building the pull policy: %w", err)
	}

	cli, err := docker.New(cfg)
	if err != nil {
		op := &DockerOperator{allow: allow, log: log, unavailableReason: "the docker client could not be built"}
		return op, fmt.Errorf("docker operator: building the daemon client: %w", err)
	}
	return newDockerOperator(clientSeam{cli: cli}, allow, cli.SocketPath(), log), nil
}

// newDockerOperator builds an operator over an injected client seam.
// NewDockerOperator is the production path; this seam is what lets a test drive
// the operator with a fake that never dials a daemon.
func newDockerOperator(
	client dockerClient,
	allow *docker.Allowlist,
	socketPath string,
	log *slog.Logger,
) *DockerOperator {
	if log == nil {
		log = slog.Default()
	}
	return &DockerOperator{client: client, allow: allow, socketPath: socketPath, log: log}
}

// Available reports whether this host has a Docker daemon the operator can use:
// a client was built and, when the client dials a filesystem socket, that socket
// is there.
//
// The socket is probed rather than remembered, so a daemon that starts after the
// agent does becomes available without a restart. A client dialling a tcp://
// target has no file to look at, so it reports available and lets the call's own
// failure answer for it. A nil operator is unavailable.
func (o *DockerOperator) Available() bool {
	if o == nil || o.client == nil {
		return false
	}
	path, ok := unixSocketPath(o.socketPath)
	if !ok {
		return true
	}
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// unixSocketPath reports whether path names a filesystem socket and returns the
// path to stat. Anything carrying a scheme other than unix is not one, and an
// empty path names nothing at all.
func unixSocketPath(path string) (string, bool) {
	trimmed := strings.TrimSpace(path)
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

// ---------------------------------------------------------------------------
// Shared helpers: the logger, the unavailable answer and cancellation
// ---------------------------------------------------------------------------

// logger returns the operator's logger, falling back to the process default so
// a hand-built operator with no logger still logs rather than panics.
func (o *DockerOperator) logger() *slog.Logger {
	if o != nil && o.log != nil {
		return o.log
	}
	return slog.Default()
}

// errString renders err for a log record: empty for a nil error, one line for
// any other, and never longer than maxLogErrorBytes bytes.
//
// The empty answer for nil keeps a record honest: an absent cause logs an empty
// attribute rather than the "<nil>" fmt prints, which would read as a cause
// spelled that way. Carriage returns and newlines become a single space, so a
// cause the daemon wrote over several lines cannot split one record in two.
// The cap is applied after that folding, on a UTF-8 rune boundary and followed
// by logErrorEllipsis, so the result is valid text for the handler and never
// exceeds the bound: cutting mid-rune would reach the log as a replacement
// character, and a bound that the mark pushed past its own value would protect
// nothing.
//
// The text is the error's own Error() and nothing else — no token, no request
// payload (plan 0.14.1: agent logs are always safe to paste). A *docker.Error
// names the verb, the code and the daemon's cause; the resolved container id is
// already a field of the record, so it is not repeated here.
func errString(err error) string {
	if err == nil {
		return ""
	}

	var b strings.Builder
	raw := err.Error()
	b.Grow(len(raw))
	space := false
	for _, r := range raw {
		if r == '\r' || r == '\n' {
			space = b.Len() > 0
			continue
		}
		if space {
			b.WriteByte(' ')
			space = false
		}
		b.WriteRune(r)
	}

	oneLine := b.String()
	if len(oneLine) <= maxLogErrorBytes {
		return oneLine
	}
	cut := maxLogErrorBytes - len(logErrorEllipsis)
	for cut > 0 && !utf8.RuneStart(oneLine[cut]) {
		cut--
	}
	return oneLine[:cut] + logErrorEllipsis
}

// nonNilContext substitutes an empty context for a nil one, so a caller that
// passes nil gets the daemon's own timeout behaviour instead of a panic.
func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// unavailableError is the answer every method gives when there is no daemon to
// ask. It is a *docker.Error carrying agent/internal/docker's own
// runtime-unavailable code and sentinel, so docker.IsUnavailable holds for it
// and FrameCode maps it to CodeRuntimeUnavailable without a special case.
func unavailableError(verb docker.Verb, reason string) error {
	return &docker.Error{
		Code: docker.CodeRuntimeUnavailable,
		Verb: verb,
		Err:  fmt.Errorf("%w: %s", docker.ErrRuntimeUnavailable, reason),
	}
}

// requireClient refuses a call by an operator that has no daemon client at all.
// A client that exists but cannot reach its socket is not this check's business:
// agent/internal/docker probes the socket per call and answers
// runtime_unavailable from there, which keeps the reason on the call that
// failed.
func (o *DockerOperator) requireClient(verb docker.Verb) error {
	if o == nil {
		return unavailableError(verb, "no Docker operator was built for this host")
	}
	if o.client == nil {
		reason := o.unavailableReason
		if reason == "" {
			reason = "no Docker client is configured for this host"
		}
		return unavailableError(verb, reason)
	}
	return nil
}

// isCancellation reports whether err is the caller giving up rather than a
// daemon failure: a cancelled context or an expired deadline, including one
// wrapped inside a transport error or inside a *docker.Error.
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// cancelledError turns a failure caused by the caller's context into the
// channel's cancelled code. Plan 0.4.5: a stream that ends because its caller
// went away is a cancellation the dashboard reports as such, never a daemon
// fault.
func cancelledError(verb docker.Verb, ctx context.Context, cause error) error {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			cause = ctxErr
		}
	}
	if cause == nil {
		cause = context.Canceled
	}
	return &DockerError{
		Code:    CodeCancelled,
		Message: fmt.Sprintf("%s was cancelled by the caller", verb),
		Err:     cause,
	}
}

// cancelledIfDone re-labels a failure that is the caller's cancellation as the
// channel's cancelled code and passes every other failure through untouched.
func cancelledIfDone(ctx context.Context, verb docker.Verb, err error) error {
	if err == nil {
		return nil
	}
	if !isCancellation(err) {
		return err
	}
	return cancelledError(verb, ctx, err)
}

// ---------------------------------------------------------------------------
// The inventory: one fresh, label-filtered list per call
// ---------------------------------------------------------------------------

// list performs one fresh listing of this host's containers and applies the
// host's label filter on top of whatever the client already filtered. It is the
// only way this file reads the inventory, so every method — including
// resolveID, which decides what an action may name — sees the same set.
func (o *DockerOperator) list(ctx context.Context) ([]docker.Container, error) {
	if err := o.requireClient(docker.VerbContainerList); err != nil {
		return nil, err
	}
	containers, err := o.client.List(ctx)
	if err != nil {
		return nil, cancelledIfDone(ctx, docker.VerbContainerList, err)
	}
	return o.filterContainers(containers), nil
}

// filterContainers drops every container outside the host's label filter. The
// client applies the same policy before it returns, and this second pass is
// deliberate belt and braces: the operator's policy is the one this file states
// its guarantees against, and a test-substituted client may not filter at all.
//
// A nil policy leaves the list as the client returned it. Only a hand-built
// operator can have one; production always has the policy NewDockerOperator
// built, and the nil *Allowlist that ValidateImage still refuses keeps pull
// fail-closed in that case.
func (o *DockerOperator) filterContainers(in []docker.Container) []docker.Container {
	if o.allow == nil {
		return in
	}
	out := make([]docker.Container, 0, len(in))
	for _, c := range in {
		if o.allow.Match(c.Labels) {
			out = append(out, c)
		}
	}
	return out
}

// List returns this host's containers. With all true — what the inventory view
// asks for — running and stopped containers are both returned with their state,
// because an operator needs to see what stopped (plan 0.1.2). With all false
// only the containers that are not stopped are returned.
func (o *DockerOperator) List(ctx context.Context, all bool) ([]docker.Container, error) {
	ctx = nonNilContext(ctx)
	containers, err := o.list(ctx)
	if err != nil {
		return nil, err
	}
	if all {
		return containers, nil
	}
	live := make([]docker.Container, 0, len(containers))
	for _, c := range containers {
		if !isStoppedState(c.State) {
			live = append(live, c)
		}
	}
	return live, nil
}

// isStoppedState reports whether a container state is one that all=false hides.
//
// The list is the set of states the daemon describes as not running: exited,
// dead, created and removing. Everything else — running, paused, restarting, and
// a state the daemon did not report — is included, so a container whose state
// could not be read is never hidden as though it had stopped.
func isStoppedState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "exited", "dead", "created", "removing":
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Resolving a container id against the host
// ---------------------------------------------------------------------------

// resolveID turns a caller-supplied container reference into the full id of a
// container this host has just listed, and refuses anything else.
//
// The request names an id, never a name or a pattern, and the value it names
// must be one of the host's own: a fresh, label-filtered List is performed for
// every call, and only a container in it can be resolved (plan 0.4.3). A full
// 64-character id matches directly; a hexadecimal prefix of at least
// minContainerIDPrefix characters matches when exactly one listed container has
// it. Everything else is unknown_container — absent, too short, not
// hexadecimal, ambiguous, or belonging to a container the label filter hides.
//
// Only the resolved full id is ever returned, so the caller's own string never
// reaches the daemon. The reason a request was refused is logged against the
// verb and the code, never against the id, because a refused request is payload
// and plan 0.4.3 keeps payload out of logs and messages.
func (o *DockerOperator) resolveID(ctx context.Context, verb docker.Verb, requested string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(requested))
	switch {
	case id == "":
		return "", o.refuseUnknownContainer(verb, "the request named no container id")
	case !isContainerIDText(id):
		return "", o.refuseUnknownContainer(verb, "the request does not name a hexadecimal container id")
	case len(id) < minContainerIDPrefix:
		return "", o.refuseUnknownContainer(verb, fmt.Sprintf(
			"a container id must be at least %d hexadecimal characters", minContainerIDPrefix,
		))
	}

	containers, err := o.list(ctx)
	if err != nil {
		return "", err
	}

	// An exact match wins first, so a caller that names a full id gets an answer
	// without a prefix scan and without any chance of the prefix branch choosing
	// another container.
	for _, c := range containers {
		if strings.EqualFold(c.ID, id) {
			return c.ID, nil
		}
	}

	matches := make([]string, 0, 2)
	for _, c := range containers {
		if strings.HasPrefix(strings.ToLower(c.ID), id) {
			matches = append(matches, c.ID)
		}
	}
	switch len(matches) {
	case 0:
		return "", o.refuseUnknownContainer(verb, "no container on this host has that id")
	case 1:
		return matches[0], nil
	default:
		return "", o.refuseUnknownContainer(verb, fmt.Sprintf(
			"%d containers on this host share that id prefix; name more of the id", len(matches),
		))
	}
}

// isContainerIDText reports whether s is a bare hexadecimal string, the only
// shape a container id or id prefix has. s is already lower-cased by resolveID,
// so upper-case hex needs no separate branch; the digit and letter ranges are
// written out rather than left to strings.ContainsAny so that the alphabet is
// visible on one line.
func isContainerIDText(s string) bool {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}

// refuseUnknownContainer logs and returns the unknown_container refusal for a
// request that named no container this host has. The verb and the reason travel
// into the log; the requested id does not.
func (o *DockerOperator) refuseUnknownContainer(verb docker.Verb, reason string) error {
	o.logger().Warn("container request refused: unknown container",
		slog.String("verb", string(verb)),
		slog.String("code", CodeUnknownContainer),
		slog.String("reason", reason),
	)
	return &DockerError{Code: CodeUnknownContainer, Message: reason}
}

// ---------------------------------------------------------------------------
// The seven operations
// ---------------------------------------------------------------------------

// Inspect returns one container's detail: the container, its process, its exit
// code, its restart count and its healthcheck.
//
// The id is resolved against a fresh list first, so an inspect can never reveal
// a container this host has not listed or the label filter hides.
func (o *DockerOperator) Inspect(ctx context.Context, id string) (docker.ContainerDetail, error) {
	ctx = nonNilContext(ctx)
	resolved, err := o.resolveID(ctx, docker.VerbContainerInspect, id)
	if err != nil {
		return docker.ContainerDetail{}, err
	}
	detail, err := o.client.Inspect(ctx, resolved)
	if err != nil {
		return docker.ContainerDetail{}, cancelledIfDone(ctx, docker.VerbContainerInspect, err)
	}
	return detail, nil
}

// Start starts one container and returns the state it ends in.
func (o *DockerOperator) Start(ctx context.Context, id string) (docker.Container, error) {
	return o.lifecycle(ctx, docker.VerbContainerStart, id)
}

// Stop stops one container and returns the state it ends in.
func (o *DockerOperator) Stop(ctx context.Context, id string) (docker.Container, error) {
	return o.lifecycle(ctx, docker.VerbContainerStop, id)
}

// Restart restarts one container and returns the state it ends in.
func (o *DockerOperator) Restart(ctx context.Context, id string) (docker.Container, error) {
	return o.lifecycle(ctx, docker.VerbContainerRestart, id)
}

// lifecycle is the one path a container state change takes: resolve the id
// against a fresh list, act on the resolved full id, then log the outcome.
//
// Each action is logged with the verb, the resolved id and the resulting state —
// never with the caller's string, and never with a payload. A failure logs the
// error's own text in place of the state, so the host-side record answers why
// the action did not happen rather than only that it did not. The audit row an
// operator's action needs is the control plane's, written from the result this
// returns (plan 0.4.3); this log line is the host-side record that the action
// happened at all.
func (o *DockerOperator) lifecycle(
	ctx context.Context,
	verb docker.Verb,
	id string,
) (docker.Container, error) {
	ctx = nonNilContext(ctx)
	resolved, err := o.resolveID(ctx, verb, id)
	if err != nil {
		return docker.Container{}, err
	}

	container, err := o.applyLifecycle(ctx, verb, resolved)
	if err != nil {
		wrapped := cancelledIfDone(ctx, verb, err)
		o.logger().Warn("container action failed",
			slog.String("verb", string(verb)),
			slog.String("container", resolved),
			slog.String("error", errString(wrapped)),
		)
		return docker.Container{}, wrapped
	}
	o.logger().Info("container action applied",
		slog.String("verb", string(verb)),
		slog.String("container", resolved),
		slog.String("state", container.State),
	)
	return container, nil
}

// applyLifecycle makes the one daemon call the verb names. The switch has no
// branch for any other verb because the only callers are Start, Stop and
// Restart; the default refuses rather than picking a call, which is what keeps
// this switch from becoming a way to reach a verb the closure does not name.
func (o *DockerOperator) applyLifecycle(
	ctx context.Context,
	verb docker.Verb,
	resolved string,
) (docker.Container, error) {
	switch verb {
	case docker.VerbContainerStart:
		return o.client.Start(ctx, resolved)
	case docker.VerbContainerStop:
		return o.client.Stop(ctx, resolved)
	case docker.VerbContainerRestart:
		return o.client.Restart(ctx, resolved)
	default:
		return docker.Container{}, &DockerError{
			Code:    CodeInternal,
			Message: fmt.Sprintf("no container lifecycle call exists for verb %q", verb),
		}
	}
}

// Logs opens a container's log stream and relays every whole line to emit, in
// the order the daemon produced it and on the calling goroutine.
//
// The demultiplexing is agent/internal/docker's: LogStream.Next hands back
// complete lines, already split on the 8-byte frame headers, and this method
// relays them without re-framing, merging or dropping any. A test that scripts
// three lines sees three emits.
//
// Pause and resume are expressed by the consumer, not here. emit is called
// synchronously, so a router whose bounded buffer is full simply does not return
// from emit; this loop then stops calling Next, the LogStream's four-batch queue
// fills, and its reader goroutine blocks on the daemon's stream — which is the
// backpressure plan 0.4.5 asks for, with the daemon blocking instead of the
// agent buffering. This file holds no queue of its own and starts no goroutine.
//
// Logs returns nil when the stream ends cleanly — the container stopped, the
// daemon closed the stream, or Close was called — the error emit returned when
// the consumer stopped reading, a cancelled error when ctx ended the stream, and
// the daemon's own error when the read failed. A nil emit discards the lines:
// the stream still runs and still ends, which is what a caller that only wants
// the container followed needs.
func (o *DockerOperator) Logs(
	ctx context.Context,
	id string,
	opts docker.LogOptions,
	emit func(docker.LogLine) error,
) error {
	ctx = nonNilContext(ctx)
	resolved, err := o.resolveID(ctx, docker.VerbContainerLogs, id)
	if err != nil {
		return err
	}

	stream, err := o.client.Logs(ctx, resolved, opts)
	if err != nil {
		return cancelledIfDone(ctx, docker.VerbContainerLogs, err)
	}
	if stream == nil {
		return &DockerError{
			Code:    CodeInternal,
			Message: "the daemon returned no log stream",
		}
	}
	// Closing is what unblocks a read the daemon never answered, so it happens
	// on every return path. A close error beside an already-reported failure has
	// nothing left to say, and beside a clean end means the transport was
	// already finished.
	defer func() { _ = stream.Close() }()

	o.logger().Info("container log stream opened",
		slog.String("verb", string(docker.VerbContainerLogs)),
		slog.String("container", resolved),
		slog.Bool("follow", opts.Follow),
	)

	lines := 0
	for {
		line, err := stream.Next(ctx)
		if err != nil {
			switch {
			case errors.Is(err, io.EOF):
				o.logger().Info("container log stream ended",
					slog.String("verb", string(docker.VerbContainerLogs)),
					slog.String("container", resolved),
					slog.Int("lines", lines),
				)
				return nil
			case isCancellation(err):
				return cancelledError(docker.VerbContainerLogs, ctx, err)
			default:
				o.logger().Warn("container log stream failed",
					slog.String("verb", string(docker.VerbContainerLogs)),
					slog.String("container", resolved),
					slog.Int("lines", lines),
					slog.String("error", errString(err)),
				)
				return err
			}
		}

		lines++
		if emit == nil {
			continue
		}
		if err := emit(line); err != nil {
			return err
		}
	}
}

// Pull pulls an image reference and relays the daemon's progress messages to
// emit, returning the reference and the digest the daemon resolved it to.
//
// The policy runs first and the daemon second: ValidateImage refuses a malformed
// reference, a registry outside the host's allowlist or an image outside its
// image allowlist with invalid_reference before the socket is looked at, so a
// refused reference costs no daemon call and reaches nothing (plan 0.4.3). The
// refusal never echoes the reference, only the reason it was refused.
//
// Progress is relayed on the calling goroutine in the order the daemon sent it.
// A consumer that stops reading — emit returns an error — is not able to stop
// the pull mid-flight, because the daemon's pull call takes a context and not a
// closer; the pull is drained to its end and the consumer's error is returned in
// place of the result. Cancelling ctx is what aborts a pull.
func (o *DockerOperator) Pull(
	ctx context.Context,
	ref string,
	emit func(docker.PullProgress) error,
) (docker.PullResult, error) {
	ctx = nonNilContext(ctx)
	if err := o.requireClient(docker.VerbImagePull); err != nil {
		return docker.PullResult{}, err
	}
	if err := o.validateReference(ref); err != nil {
		return docker.PullResult{}, err
	}

	var emitErr error
	progress := func(p docker.PullProgress) {
		if emitErr != nil || emit == nil {
			return
		}
		if err := emit(p); err != nil {
			emitErr = err
		}
	}

	result, err := o.client.Pull(ctx, ref, progress)
	if emitErr != nil {
		return docker.PullResult{}, emitErr
	}
	if err != nil {
		return docker.PullResult{}, cancelledIfDone(ctx, docker.VerbImagePull, err)
	}
	o.logger().Info("image pulled",
		slog.String("verb", string(docker.VerbImagePull)),
		slog.String("reference", result.Reference),
		slog.String("digest", result.Digest),
	)
	return result, nil
}

// validateReference runs the host's image policy. A failure is a
// *docker.Error carrying the sibling's invalid-reference code, so
// docker.IsUnavailable-style classification, errors.Is against the policy's
// sentinels and FrameCode all work off the one error.
//
// A nil policy refuses every reference: (*Allowlist).ValidateImage answers a nil
// receiver with ErrRegistryNotAllowed, so the fail-closed default holds here
// without a branch of its own.
func (o *DockerOperator) validateReference(ref string) error {
	if err := o.allow.ValidateImage(ref); err != nil {
		return &docker.Error{
			Code: docker.CodeInvalidReference,
			Verb: docker.VerbImagePull,
			Err:  err,
		}
	}
	return nil
}

// FrameCode maps any container-operation failure onto the stable code the
// control plane relays to the dashboard and the explanation the agent logs
// beside it. router.go needs no switch of its own: every docker.* failure it
// answers goes through here.
//
// The classification, in order:
//
//   - a *DockerError already carries its channel code — unknown_container or
//     cancelled;
//   - a cancellation through any wrapper is cancelled, so a stream that ended
//     because its caller went away is never reported as a daemon fault;
//   - a *docker.Error carries the daemon package's own codes: runtime_unavailable
//     and invalid_reference travel as themselves, a daemon rejection is
//     daemon_error, and verb_not_allowed is internal, because a verb removed
//     from an allowlist compiled into this binary is an agent-side invariant
//     failure rather than anything the daemon said;
//   - anything else that reads as an unavailable runtime is runtime_unavailable,
//     and every remaining failure is daemon_error.
//
// The message is always non-empty for a non-nil error and never holds a request
// payload: the reasons the errors carry name what was wrong, never what was
// sent. A nil error has no code and no message.
func FrameCode(err error) (code, message string) {
	if err == nil {
		return "", ""
	}

	var opErr *DockerError
	if errors.As(err, &opErr) {
		code = opErr.Code
		if code == "" {
			code = CodeInternal
		}
		message = opErr.Message
		if message == "" {
			message = opErr.Error()
		}
		return code, message
	}

	if isCancellation(err) {
		return CodeCancelled, "the container operation was cancelled"
	}

	var daemonErr *docker.Error
	if errors.As(err, &daemonErr) {
		switch daemonErr.Code {
		case docker.CodeRuntimeUnavailable:
			return CodeRuntimeUnavailable, daemonErr.Error()
		case docker.CodeInvalidReference:
			return CodeInvalidReference, daemonErr.Error()
		case docker.CodeVerbNotAllowed:
			return CodeInternal, daemonErr.Error()
		default:
			return CodeDaemonError, daemonErr.Error()
		}
	}

	if docker.IsUnavailable(err) {
		return CodeRuntimeUnavailable, err.Error()
	}
	return CodeDaemonError, err.Error()
}
