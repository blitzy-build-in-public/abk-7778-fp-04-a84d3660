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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// This file is the deploy runner behind the `deploy.run` and `deploy.rollback`
// streams (plan 0.1.2 F7, 0.4.3, 0.4.8).
//
// A deploy is a fetch of the configured target's git checkout followed by a
// hard reset to the branch head — or to one named commit — and a restart of the
// service the checkout feeds. A rollback is the same operation aimed at a
// previously recorded commit. There is no build step and no health gate on the
// host: the control plane records what landed and how the run ended.
//
// Two rules shape everything below.
//
// No shell, anywhere. Every command is an argv built from the configured
// deployment target — repository path, remote, branch, unit or compose service
// — and never from anything a request carries. The request names a configured
// target by id and, at most, a revision: the revision is validated against a
// ref grammar and then resolved in this process against the refs the remote
// advertises, and what git is handed is the 40-hex commit that resolution
// produced (plan 0.4.3). Nothing a request supplies is ever split on whitespace
// or handed to a shell, so an operator-supplied string cannot become a command.
//
// Idempotent per request id. The control plane retries a run it did not hear the
// end of, so a request id this host has already finished answers with the
// recorded result instead of deploying a second time. One deployment runs at a
// time: a second request arriving mid-run is refused with `busy` rather than
// interleaved on the same checkout.

// Stable error codes this file adds to the channel vocabulary (see frames.go).
const (
	// CodeSystemdUnavailable answers a systemd target on a host with no
	// `systemctl`: plan 0.4.3 requires the failure before any git work, so the
	// failure leaves the checkout untouched.
	CodeSystemdUnavailable = "systemd_unavailable"

	// CodeRepoPathUnavailable answers a target whose configured checkout is not
	// a directory on this host. Plan 0.7.2 requires repo_path to exist on the
	// host, and plan 0.4.3 keeps the check here because the control plane
	// cannot see a host filesystem. The refusal happens before any git work,
	// so the checkout is left untouched.
	CodeRepoPathUnavailable = "repo_path_unavailable"

	// CodeDeployFailed answers a run that started and could not finish — a git
	// command that failed, a restart that failed, a target that no longer
	// exists. The control plane records it as a failed deployment.
	CodeDeployFailed = "deploy_failed"
)

const (
	// maxStreamLineChars caps one output line relayed to the control plane. A
	// build's output line can be arbitrarily long, and a single line must not be
	// able to exceed the frame bound; the tail keeps the message, which is where
	// a long line says what went wrong.
	maxStreamLineChars = 4096

	// maxRememberedRuns bounds the idempotency table: the control plane's
	// requests are short-lived, and 64 recent runs is far more than the retry
	// window can reach.
	maxRememberedRuns = 64

	// gitCommandTimeout bounds one git command. A fetch from a wedged remote must
	// not hold the single deploy slot for the life of the process; the stream's
	// own context still cancels earlier.
	gitCommandTimeout = 2 * time.Minute

	// restartTimeout bounds the service restart command the same way.
	restartTimeout = 2 * time.Minute

	// maxRevisionLength bounds a revision string before the grammar is applied,
	// so a megabyte-long "revision" is refused without a regexp walking it.
	maxRevisionLength = 128
)

// DeployRequest is one operator deploy: which configured target, which revision
// to land on and the request id that makes the run idempotent.
//
// Revision is empty for the configured branch's head — the ordinary deploy —
// and a commit sha, branch or tag name for a deploy aimed at a specific commit.
// TargetID and RequestID are strings on this side; the control plane's payload
// carries target_id as a JSON number, and the router formats it to the decimal
// spelling a configured target's id uses.
type DeployRequest struct {
	TargetID  string
	Revision  string
	RequestID string
}

// DeployResult is how one run ended. Its JSON form is the payload of the
// stream's terminal frame, which the control plane reads field by field
// (backend/app/services/deployments.py `_build_outcome`): `status` is
// "succeeded" or "failed", the two shas are 40 lower-case hex or absent, and an
// `error` always fails the run.
type DeployResult struct {
	Status  string `json:"status"`
	FromSHA string `json:"from_sha,omitempty"`
	ToSHA   string `json:"to_sha,omitempty"`
	Error   string `json:"error,omitempty"`
}

// Succeeded reports whether the run landed on its commit and restarted cleanly.
func (r DeployResult) Succeeded() bool { return r.Status == "succeeded" }

// DeployError is a deploy refusal or failure that carries a stable channel code
// so the router answers with stream.error rather than a terminal result.
type DeployError struct {
	Code    string
	Message string
	Err     error
}

// Error renders the code and message the handler logs beside the failure.
func (e *DeployError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return fmt.Sprintf("deploy %s: %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("deploy %s: %s", e.Code, e.Message)
}

// Unwrap exposes the wrapped cause to errors.Is and errors.As.
func (e *DeployError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// DeployCode reports the channel error code a deploy failure carries and
// whether it carries one at all. A failure with no code is answered with
// CodeInternal, the same rule PTYCode and LogReadCode follow.
func DeployCode(err error) (string, bool) {
	var deployErr *DeployError
	if errors.As(err, &deployErr) && deployErr.Code != "" {
		return deployErr.Code, true
	}
	return "", false
}

// emitter relays one output line of a run to the control plane, naming which of
// the command's two streams produced it ("stdout" or "stderr"). Returning an
// error stops the run: the stream it was writing to is gone.
type emitter func(stream, line string) error

// Deployer owns the host's deployment targets and runs them one at a time.
//
// The targets are the configured (or pushed) deployment_targets list; SetTargets
// swaps it when a config.sync frame lands. Nothing else about a run is mutable
// state: the idempotency table and the busy flag are the only bookkeeping.
type Deployer struct {
	mu        sync.Mutex
	targets   map[string]config.DeploymentTarget
	log       *slog.Logger
	systemdOK func() bool

	// active is true while a run holds the single deploy slot.
	active bool
	// results remembers how the last runs of each request id ended.
	results     map[string]DeployResult
	resultOrder []string

	// exec runs one argv, relays its output to emit and hands back what it
	// printed. It is the only process boundary in this file: the commands a run
	// streams — git fetch, git reset and the service restart — and the git
	// look-ups whose output this file parses — rev-parse and ls-remote — all go
	// through it, so a test can intercept a whole deployment without the git
	// binary and without a repository on disk.
	exec func(ctx context.Context, dir string, extraEnv []string, argv []string, emit emitter) (stdout, stderr string, err error)
}

// NewDeployer returns a deployer over the configured targets. systemdAvailable
// is the probe the agent ran once at startup (plan 0.4.3): a nil probe is read
// as "systemd is not available", which is the fail-closed direction — a target
// that needs systemctl is refused with systemd_unavailable rather than started
// and failed later.
func NewDeployer(
	targets []config.DeploymentTarget,
	log *slog.Logger,
	systemdAvailable func() bool,
) *Deployer {
	if log == nil {
		log = slog.Default()
	}
	if systemdAvailable == nil {
		systemdAvailable = func() bool { return false }
	}
	d := &Deployer{
		targets:   make(map[string]config.DeploymentTarget, len(targets)),
		log:       log,
		systemdOK: systemdAvailable,
		results:   make(map[string]DeployResult),
		exec:      execCommand,
	}
	d.SetTargets(targets)
	return d
}

// logger returns a non-nil logger so a zero-value Deployer is still usable.
func (d *Deployer) logger() *slog.Logger {
	if d.log != nil {
		return d.log
	}
	return slog.Default()
}

// SetTargets replaces the deployable target set. The map is rebuilt under the
// lock, so a run already in flight keeps the target it looked up.
func (d *Deployer) SetTargets(targets []config.DeploymentTarget) {
	next := make(map[string]config.DeploymentTarget, len(targets))
	for _, t := range targets {
		next[t.ID] = t
	}
	d.mu.Lock()
	d.targets = next
	d.mu.Unlock()
}

// Lookup returns the configured target with this id.
func (d *Deployer) Lookup(targetID string) (config.DeploymentTarget, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.targets[targetID]
	return t, ok
}

// Run deploys the target: the configured branch head when req.Revision is empty,
// or the named revision.
//
// The returned error is a *DeployError for a refusal that kept the run from
// starting (busy, invalid request or revision, systemd_unavailable,
// repo_path_unavailable) — the router answers those with stream.error. A run
// that started and failed returns a failed DeployResult with a nil error,
// because a failed deployment is a result the operator reads rather than a
// protocol error.
func (d *Deployer) Run(
	ctx context.Context,
	target config.DeploymentTarget,
	req DeployRequest,
	emit emitter,
) (DeployResult, error) {
	revision := strings.TrimSpace(req.Revision)
	if revision != "" {
		if err := validateRevision(revision); err != nil {
			return DeployResult{}, err
		}
	}
	return d.run(ctx, target, revision, req.RequestID, emit)
}

// Rollback redeploys a commit this host previously landed. sha must be the
// 40-character lower-case hex commit the control plane recorded; anything else
// is refused as an invalid payload before git is invoked.
func (d *Deployer) Rollback(
	ctx context.Context,
	target config.DeploymentTarget,
	sha string,
	req DeployRequest,
	emit emitter,
) (DeployResult, error) {
	revision := strings.TrimSpace(sha)
	if !isFullSHA(revision) {
		return DeployResult{}, &DeployError{
			Code:    CodeInvalidPayload,
			Message: fmt.Sprintf("rollback sha %q is not a 40-character lower-case hex commit", sha),
		}
	}
	return d.run(ctx, target, revision, req.RequestID, emit)
}

// run holds the single deploy slot for the length of one deployment, answers a
// repeated request id from the idempotency table, and records what happened.
func (d *Deployer) run(
	ctx context.Context,
	target config.DeploymentTarget,
	revision, requestID string,
	emit emitter,
) (DeployResult, error) {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return DeployResult{}, &DeployError{
			Code:    CodeInvalidPayload,
			Message: "request_id is required to make a deployment idempotent",
		}
	}
	if strings.TrimSpace(target.ID) == "" {
		return DeployResult{}, &DeployError{
			Code:    CodeDeployFailed,
			Message: "the deployment target carries no id",
		}
	}

	// A systemd target on a host without systemctl fails before any git work
	// (plan 0.4.3): the checkout must be left exactly as the operator had it.
	if target.ServiceKind == "systemd" && !d.systemdAvailable() {
		return DeployResult{}, &DeployError{
			Code: CodeSystemdUnavailable,
			Message: "this host has no systemctl, so a systemd service target cannot be restarted; " +
				"configure a compose target instead",
		}
	}

	// Plan 0.7.2 requires the configured checkout to exist on the host, and
	// plan 0.4.3 puts the check here: the control plane cannot see a host
	// filesystem. A repo_path this host cannot use is refused before any git
	// work, so git is never handed a directory that is not there.
	if err := repoPathUnavailable(target.RepoPath); err != nil {
		return DeployResult{}, &DeployError{
			Code:    CodeRepoPathUnavailable,
			Message: err.Error(),
		}
	}

	d.mu.Lock()
	if prior, done := d.results[requestID]; done {
		d.mu.Unlock()
		d.logger().Info("deploy request already answered",
			slog.String("request_id", requestID),
			slog.String("target_id", target.ID),
			slog.String("status", prior.Status),
		)
		return prior, nil
	}
	if d.active {
		d.mu.Unlock()
		return DeployResult{}, &DeployError{
			Code:    CodeBusy,
			Message: "another deployment is running on this host",
		}
	}
	d.active = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.active = false
		d.mu.Unlock()
	}()

	started := time.Now()
	result := d.deploy(ctx, target, revision, emit)
	d.logger().Info("deploy finished",
		slog.String("request_id", requestID),
		slog.String("target_id", target.ID),
		slog.String("revision", revision),
		slog.String("status", result.Status),
		slog.String("from_sha", result.FromSHA),
		slog.String("to_sha", result.ToSHA),
		slog.Duration("duration", time.Since(started)),
	)

	d.remember(requestID, result)
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	return result, nil
}

// remember records a finished run's result for the idempotency table, evicting
// the oldest entry past maxRememberedRuns.
func (d *Deployer) remember(requestID string, result DeployResult) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.results == nil {
		d.results = make(map[string]DeployResult)
	}
	if _, exists := d.results[requestID]; !exists {
		d.resultOrder = append(d.resultOrder, requestID)
	}
	d.results[requestID] = result
	for len(d.resultOrder) > maxRememberedRuns {
		oldest := d.resultOrder[0]
		d.resultOrder = d.resultOrder[1:]
		delete(d.results, oldest)
	}
}

// systemdAvailable consults the startup probe, tolerating a nil function so a
// zero-value Deployer fails closed.
func (d *Deployer) systemdAvailable() bool {
	if d.systemdOK == nil {
		return false
	}
	return d.systemdOK()
}

// execFn returns the process boundary, defaulting to the real one so a
// zero-value Deployer still runs.
func (d *Deployer) execFn() func(context.Context, string, []string, []string, emitter) (string, string, error) {
	if d.exec == nil {
		return execCommand
	}
	return d.exec
}

// deploy performs the run and turns every failure into a failed result, so a
// started deployment always reports how it ended.
func (d *Deployer) deploy(
	ctx context.Context,
	target config.DeploymentTarget,
	revision string,
	emit emitter,
) DeployResult {
	// Every line a run relays — the command echoes written here and git's own
	// stdout and stderr — leaves through this filter: the lines become the
	// deployment's persisted output excerpt, so a configured remote URL that
	// embeds credentials must not reach the stream with them intact.
	if emit != nil {
		relay := emit
		emit = func(stream, line string) error {
			return relay(stream, redactRemoteIn(line, target.Remote))
		}
	}

	say := func(line string) {
		if emit == nil {
			return
		}
		// A failure to relay an output line is not a failure of the run: the
		// stream's own context is what stops the work, and the terminal frame
		// carries the result either way.
		_ = emit("stdout", line)
	}

	if err := validateTargetForRun(target); err != nil {
		return DeployResult{Status: "failed", Error: err.Error()}
	}

	fromSHA, err := d.resolveCommit(ctx, target.RepoPath, "HEAD^{commit}")
	if err != nil {
		return DeployResult{
			Status: "failed",
			Error:  fmt.Sprintf("the checkout at %s has no readable HEAD: %v", target.RepoPath, err),
		}
	}

	toSHA, err := d.fetchAndResolve(ctx, target, revision, emit)
	if err != nil {
		if ctx.Err() != nil {
			return DeployResult{
				Status:  "failed",
				FromSHA: fromSHA,
				Error:   "the deployment was cancelled before it landed a commit",
			}
		}
		return DeployResult{Status: "failed", FromSHA: fromSHA, Error: err.Error()}
	}

	// The hard reset is what makes the checkout match the commit the control
	// plane is about to record: a dirty tree, a detached head or a merged branch
	// all end up at toSHA.
	say("+ git reset --hard " + toSHA)
	if err := d.runStreaming(ctx, target.RepoPath, nil,
		[]string{"git", "reset", "--hard", toSHA}, emit, gitCommandTimeout); err != nil {
		return DeployResult{
			Status:  "failed",
			FromSHA: fromSHA,
			Error:   fmt.Sprintf("git reset to %s failed: %v", toSHA, err),
		}
	}
	landed, err := d.resolveCommit(ctx, target.RepoPath, "HEAD^{commit}")
	if err != nil || landed != toSHA {
		detail := "HEAD did not move to the requested commit"
		if err != nil {
			detail = err.Error()
		}
		return DeployResult{
			Status:  "failed",
			FromSHA: fromSHA,
			Error:   fmt.Sprintf("the checkout is not at %s after the reset: %s", toSHA, detail),
		}
	}

	argv, err := restartArgv(target)
	if err != nil {
		return DeployResult{Status: "failed", FromSHA: fromSHA, Error: err.Error()}
	}
	say("+ " + strings.Join(argv, " "))
	if err := d.runStreaming(ctx, target.RepoPath, nil, argv, emit, restartTimeout); err != nil {
		return DeployResult{
			Status:  "failed",
			FromSHA: fromSHA,
			ToSHA:   toSHA,
			Error:   fmt.Sprintf("%s failed: %v", argv[0], err),
		}
	}

	return DeployResult{Status: "succeeded", FromSHA: fromSHA, ToSHA: toSHA}
}

// fetchAndResolve fetches the target's remote and returns the commit the
// revision names: the configured branch's remote head for an empty revision, a
// branch or tag resolved against the refs the remote advertises, or the named
// commit itself when the revision is a full sha. Only a 40-hex commit sha ever
// enters a git argv (plan 0.4.3): the ref name is matched in this process. Every
// fetched sha is resolved on the remote's side of the graph — FETCH_HEAD — so a
// stale local branch can never be landed.
func (d *Deployer) fetchAndResolve(
	ctx context.Context,
	target config.DeploymentTarget,
	revision string,
	emit emitter,
) (string, error) {
	switch {
	case revision == "":
		return d.fetchRef(ctx, target, target.Branch, emit)
	case isFullSHA(revision):
		// The commit may already be in the object store from an earlier fetch; a
		// plain fetch brings in everything the remote's refs reach first.
		if sha, err := d.resolveCommit(ctx, target.RepoPath, revision+"^{commit}"); err == nil && sha == revision {
			return sha, nil
		}
		if err := d.fetch(ctx, target, nil, emit); err != nil {
			return "", fmt.Errorf("git fetch %s failed: %w", redactRemote(target.Remote), err)
		}
		if sha, err := d.resolveCommit(ctx, target.RepoPath, revision+"^{commit}"); err == nil && sha == revision {
			return sha, nil
		}
		// Not reachable from any branch or tag: ask for the commit itself, which
		// a server that allows it will serve.
		if err := d.fetch(ctx, target, []string{revision}, emit); err != nil {
			return "", fmt.Errorf("commit %s is not on the remote: %w", revision, err)
		}
		sha, err := d.resolveCommit(ctx, target.RepoPath, "FETCH_HEAD^{commit}")
		if err != nil || sha != revision {
			return "", fmt.Errorf("commit %s could not be fetched from %s", revision, redactRemote(target.Remote))
		}
		return sha, nil
	default:
		return d.fetchRef(ctx, target, revision, emit)
	}
}

// remoteRef is one ref the remote's advertisement lists: its full refname, the
// sha the ref points at, and — for an annotated tag — the commit its `^{}` line
// says the tag object peels to.
type remoteRef struct {
	name   string
	sha    string
	peeled string
}

// commit is the commit sha the ref lands on: the peeled commit when the remote
// advertised one, the ref's own sha otherwise. A branch and a lightweight tag
// carry their commit directly and advertise no `^{}` line.
func (r remoteRef) commit() string {
	if r.peeled != "" {
		return r.peeled
	}
	return r.sha
}

// fetchRef lands ref — the configured branch for an ordinary deploy, or the
// branch or tag a request named — without handing that name to git. It resolves
// the name against the remote's own advertisement, fetches the advertised sha
// by value, and confirms FETCH_HEAD is the commit the remote advertised before
// returning it (plan 0.4.3).
func (d *Deployer) fetchRef(
	ctx context.Context,
	target config.DeploymentTarget,
	ref string,
	emit emitter,
) (string, error) {
	var advertised remoteRef
	if isFullSHA(ref) {
		// A configured branch spelled as a full commit sha names that commit
		// rather than a ref the remote advertises, the same way a request's
		// sha revision does.
		advertised = remoteRef{name: ref, sha: ref}
	} else {
		var err error
		advertised, err = d.resolveRef(ctx, target, ref, emit)
		if err != nil {
			return "", err
		}
	}
	// The ref's own sha is what gets fetched, never only the peeled commit: the
	// remote advertised the ref itself, so its tip is proven servable, and for
	// an annotated tag that tip carries the commit the `^{}` line named.
	if err := d.fetch(ctx, target, []string{advertised.sha}, emit); err != nil {
		return "", fmt.Errorf("git fetch %s %s failed: %w", redactRemote(target.Remote), advertised.sha, err)
	}
	sha, err := d.resolveCommit(ctx, target.RepoPath, "FETCH_HEAD^{commit}")
	if err != nil {
		return "", fmt.Errorf("the fetched ref %s does not name a commit: %w", ref, err)
	}
	if want := advertised.commit(); sha != want {
		return "", fmt.Errorf("the remote resolved %s to %s, but the fetch landed on %s", ref, want, sha)
	}
	return sha, nil
}

// resolveRef matches ref against the refs the remote advertises and returns the
// advertisement naming the commit to land on. `git ls-remote` is asked for the
// whole heads-and-tags advertisement and never receives the name, so the
// request-supplied text stays in this process (plan 0.4.3).
func (d *Deployer) resolveRef(
	ctx context.Context,
	target config.DeploymentTarget,
	ref string,
	emit emitter,
) (remoteRef, error) {
	remote := redactRemote(target.Remote)
	if emit != nil {
		_ = emit("stdout", "+ git ls-remote --heads --tags "+remote)
	}
	out, err := d.listRemoteRefs(ctx, target.RepoPath, target.Remote)
	if err != nil {
		return remoteRef{}, fmt.Errorf("git ls-remote %s failed: %w", remote, err)
	}
	refs, err := parseRefAdvertisement(out)
	if err != nil {
		return remoteRef{}, fmt.Errorf("the ref advertisement from %s could not be read: %w", remote, err)
	}
	advertised, ok := matchRemoteRef(refs, ref)
	if !ok {
		return remoteRef{}, fmt.Errorf("remote %s advertises no branch or tag named %s", remote, ref)
	}
	return advertised, nil
}

// listRemoteRefs runs `git ls-remote --heads --tags <remote>` in dir and returns
// its standard output: one `<sha>\t<refname>` line per advertised ref. It runs
// with GIT_TERMINAL_PROMPT=0, like `git fetch`, so a remote that wants
// credentials fails instead of waiting on a prompt, and through the process
// boundary like every other command, with nothing to stream: the advertisement
// on its standard output is what this run reads.
func (d *Deployer) listRemoteRefs(ctx context.Context, dir, remote string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, gitCommandTimeout)
	defer cancel()

	stdout, stderr, err := d.execFn()(runCtx, dir, []string{"GIT_TERMINAL_PROMPT=0"},
		[]string{"git", "ls-remote", "--heads", "--tags", remote}, nil)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			return "", fmt.Errorf("git ls-remote timed out after %s", gitCommandTimeout)
		}
		// git's own fatal message can repeat the remote URL it failed to reach,
		// so the detail is scrubbed before it is returned: the caller turns this
		// error into the deployment's recorded failure text.
		detail := redactRemoteIn(strings.TrimSpace(stderr), remote)
		if detail == "" {
			detail = err.Error()
		}
		return "", errors.New(detail)
	}
	return stdout, nil
}

// parseRefAdvertisement reads the lines `git ls-remote` prints into the refs
// they describe. An annotated tag adds a `<sha>\t<refname>^{}` line naming the
// commit the tag object peels to; it is folded into the ref it annotates.
func parseRefAdvertisement(out string) ([]remoteRef, error) {
	var refs []remoteRef
	index := make(map[string]int)
	peeled := make(map[string]string)
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		sha, name, ok := strings.Cut(line, "\t")
		if !ok || !isFullSHA(sha) || name == "" {
			return nil, fmt.Errorf("unexpected ls-remote line %q", line)
		}
		if base, isPeeled := strings.CutSuffix(name, "^{}"); isPeeled {
			peeled[base] = sha
			continue
		}
		index[name] = len(refs)
		refs = append(refs, remoteRef{name: name, sha: sha})
	}
	for base, sha := range peeled {
		if i, ok := index[base]; ok {
			refs[i].peeled = sha
		}
	}
	return refs, nil
}

// matchRemoteRef picks the advertised ref the name asks for, expanding a short
// name the way git itself does: refs/<name>, then refs/tags/<name>, then
// refs/heads/<name>, so a name that is both a tag and a branch resolves to the
// tag as it would in git. A name that already starts with refs/ matches only
// itself.
func matchRemoteRef(refs []remoteRef, name string) (remoteRef, bool) {
	candidates := []string{"refs/" + name, "refs/tags/" + name, "refs/heads/" + name}
	if strings.HasPrefix(name, "refs/") {
		candidates = []string{name}
	}
	for _, candidate := range candidates {
		for _, ref := range refs {
			if ref.name == candidate {
				return ref, true
			}
		}
	}
	return remoteRef{}, false
}

// fetch runs `git fetch --prune <remote> [sha]` as one streamed command. The
// real remote stays in the argv — git needs it to connect — and the echo carries
// it redacted, because the echo is relayed to the browser and persisted.
func (d *Deployer) fetch(
	ctx context.Context,
	target config.DeploymentTarget,
	ref []string,
	emit emitter,
) error {
	argv := []string{"git", "fetch", "--prune", target.Remote}
	argv = append(argv, ref...)
	if emit != nil {
		_ = emit("stdout", "+ "+redactRemoteIn(strings.Join(argv, " "), target.Remote))
	}
	return d.runStreaming(ctx, target.RepoPath, []string{"GIT_TERMINAL_PROMPT=0"}, argv, emit, gitCommandTimeout)
}

// remoteUserinfo returns the "user@" or "user:password@" prefix of a remote URL
// — the part that can carry a credential — including its trailing '@'. It
// returns "" for a remote that has no URL userinfo: a configured name such as
// "origin", a local path, or an scp-style "git@host:path", whose user belongs to
// the ssh transport rather than to a URL.
func remoteUserinfo(remote string) string {
	sep := strings.Index(remote, "://")
	if sep < 0 {
		return ""
	}
	// An '@' past the authority's first '/', '?' or '#' belongs to the path or
	// the query, not to a userinfo, so the authority is cut there first.
	authority := remote[sep+3:]
	if end := strings.IndexAny(authority, "/?#"); end >= 0 {
		authority = authority[:end]
	}
	// The last '@' of the authority closes the userinfo, the way git and libcurl
	// split the URL: a password carrying an unescaped '@' then stays inside the
	// part that is redacted instead of slipping out past the first one.
	at := strings.LastIndexByte(authority, '@')
	if at <= 0 {
		return ""
	}
	return authority[:at+1]
}

// redactRemote renders a remote with its URL userinfo replaced by "***@", so a
// command echo or an error can name the remote without carrying the credential
// it embeds: https://alice:token@host/repo.git becomes https://***@host/repo.git.
func redactRemote(remote string) string {
	userinfo := remoteUserinfo(remote)
	if userinfo == "" {
		return remote
	}
	return strings.Replace(remote, userinfo, "***@", 1)
}

// redactRemoteIn scrubs the remote's URL userinfo wherever it appears in text,
// because git's own output repeats the remote URL it failed to reach. The
// Go-quoted spelling of the userinfo is scrubbed as well: error messages built
// with %q escape the value, and the escaped form would otherwise slip through
// the literal replacement.
func redactRemoteIn(text, remote string) string {
	userinfo := remoteUserinfo(remote)
	if userinfo == "" {
		return text
	}
	text = strings.ReplaceAll(text, userinfo, "***@")
	quoted := strconv.Quote(userinfo)
	if escaped := quoted[1 : len(quoted)-1]; escaped != userinfo {
		text = strings.ReplaceAll(text, escaped, "***@")
	}
	return text
}

// runStreaming runs one argv in dir with its output relayed line by line and its
// duration bounded.
func (d *Deployer) runStreaming(
	ctx context.Context,
	dir string,
	extraEnv []string,
	argv []string,
	emit emitter,
	timeout time.Duration,
) error {
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// An emitter that fails means the stream is gone; cancel so a command that
	// has nothing left to report against does not keep the deploy slot.
	wrapped := emit
	if emit != nil {
		var once sync.Once
		wrapped = func(stream, line string) error {
			if err := emit(stream, line); err != nil {
				once.Do(cancel)
				return err
			}
			return nil
		}
	}
	// The streams are relayed as they arrive; the copies the boundary hands back
	// are for the look-ups that parse a command's output, so a streamed command
	// discards them.
	_, _, err := d.execFn()(runCtx, dir, extraEnv, argv, wrapped)
	if err != nil && ctx.Err() == nil && errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%s timed out after %s", argv[0], timeout)
	}
	return err
}

// resolveCommit runs `git rev-parse --verify --end-of-options <rev>` in dir and
// returns the 40-character lower-case commit sha it names. It runs through the
// process boundary like every other command, with nothing to stream: the sha on
// its standard output is what this run reads.
func (d *Deployer) resolveCommit(ctx context.Context, dir, rev string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, gitCommandTimeout)
	defer cancel()

	stdout, stderr, err := d.execFn()(runCtx, dir, []string{"GIT_TERMINAL_PROMPT=0"},
		[]string{"git", "rev-parse", "--verify", "--end-of-options", rev}, nil)
	if err != nil {
		detail := strings.TrimSpace(stderr)
		if detail == "" {
			detail = err.Error()
		}
		return "", errors.New(detail)
	}
	sha := strings.TrimSpace(stdout)
	if !isFullSHA(sha) {
		return "", fmt.Errorf("git rev-parse %s answered %q, which is not a commit sha", rev, sha)
	}
	return sha, nil
}

// restartArgv builds the service-restart argv for a target from its configured
// fields alone (plan 0.4.3).
func restartArgv(target config.DeploymentTarget) ([]string, error) {
	switch target.ServiceKind {
	case "systemd":
		if err := validateArgToken("service_name", target.ServiceName); err != nil {
			return nil, err
		}
		return []string{"systemctl", "restart", target.ServiceName}, nil
	case "compose":
		if err := validateArgToken("service_name", target.ServiceName); err != nil {
			return nil, err
		}
		if !filepath.IsAbs(target.ComposeFile) {
			return nil, fmt.Errorf("compose_file %q is not an absolute path", target.ComposeFile)
		}
		// --no-deps: only the named service is recreated; its dependencies are
		// already running on this host and are not this target's to restart.
		return []string{
			"docker", "compose", "-f", target.ComposeFile, "up", "-d", "--no-deps", target.ServiceName,
		}, nil
	default:
		return nil, fmt.Errorf("service_kind %q is neither systemd nor compose", target.ServiceKind)
	}
}

// validateTargetForRun re-checks the fields a run depends on. The configuration
// loader already validated them; a target that arrived through a pushed
// configuration is validated by config.ApplyManaged, so this is a guard against
// a zero-value target rather than a second policy.
func validateTargetForRun(target config.DeploymentTarget) error {
	if strings.TrimSpace(target.ID) == "" {
		return errors.New("the deployment target carries no id")
	}
	if !filepath.IsAbs(target.RepoPath) {
		return fmt.Errorf("repo_path %q is not an absolute path", target.RepoPath)
	}
	if err := validateArgToken("remote", target.Remote); err != nil {
		// The configured value is what gets validated; the message reports it
		// redacted, because a remote URL may embed credentials.
		return errors.New(redactRemoteIn(err.Error(), target.Remote))
	}
	if strings.TrimSpace(target.Branch) == "" {
		return errors.New("branch is empty")
	}
	if err := validateRevision(target.Branch); err != nil {
		return err
	}
	switch target.ServiceKind {
	case "systemd", "compose":
	default:
		return fmt.Errorf("service_kind %q is neither systemd nor compose", target.ServiceKind)
	}
	return nil
}

// repoPathUnavailable reports why the target's configured checkout cannot be
// deployed from this host, or nil when it can. Plan 0.7.2 requires
// deployment_targets.repo_path to exist on the host, and plan 0.4.3 keeps the
// check on the host, in the deploy runner, because the control plane cannot see
// a host filesystem. Only an absolute path is stat'ed: a relative one would
// resolve against this process's own working directory, and validateTargetForRun
// still refuses it as a failed result. os.Stat follows symlinks, which is what a
// checkout reached through one needs.
func repoPathUnavailable(repoPath string) error {
	if !filepath.IsAbs(repoPath) {
		return nil
	}
	info, err := os.Stat(repoPath)
	if err != nil {
		return fmt.Errorf("repo_path %q is not reachable on this host: %w", repoPath, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("repo_path %q is not a directory on this host (mode %s)", repoPath, info.Mode())
	}
	return nil
}

// validateArgToken refuses a configured value that would become an option to
// the command it is passed to, or that carries whitespace or control characters
// a single argv word cannot represent.
func validateArgToken(field, value string) error {
	if value == "" {
		return fmt.Errorf("%s is empty", field)
	}
	if strings.HasPrefix(value, "-") {
		return fmt.Errorf("%s %q starts with '-', which the command would read as an option", field, value)
	}
	for _, r := range value {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("%s %q contains whitespace or a control character", field, value)
		}
	}
	return nil
}

// validateRevision enforces the ref grammar a deploy request's revision must
// match before it reaches git: a non-empty, bounded string of the characters a
// branch, tag or commit name uses, with no leading dash, no path traversal and
// no revision-expression syntax.
func validateRevision(revision string) error {
	if len(revision) > maxRevisionLength {
		return &DeployError{
			Code:    CodeInvalidPayload,
			Message: fmt.Sprintf("revision is %d characters, longer than %d", len(revision), maxRevisionLength),
		}
	}
	if strings.HasPrefix(revision, "-") {
		return &DeployError{
			Code:    CodeInvalidPayload,
			Message: "revision starts with '-', which git would read as an option",
		}
	}
	if strings.Contains(revision, "..") || strings.Contains(revision, "@{") ||
		strings.Contains(revision, "//") || strings.Contains(revision, "\\") ||
		strings.HasSuffix(revision, "/") || strings.HasSuffix(revision, ".") ||
		strings.HasSuffix(revision, ".lock") {
		return &DeployError{
			Code:    CodeInvalidPayload,
			Message: fmt.Sprintf("revision %q is not a branch, tag or commit name", revision),
		}
	}
	for _, r := range revision {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.' || r == '_' || r == '/' || r == '-':
		default:
			return &DeployError{
				Code:    CodeInvalidPayload,
				Message: fmt.Sprintf("revision %q contains a character a ref name cannot hold", revision),
			}
		}
	}
	return nil
}

// isFullSHA reports whether s is a 40-character lower-case hexadecimal commit
// sha — the spelling the control plane's deployments table requires.
func isFullSHA(s string) bool {
	if len(s) != 40 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f':
		default:
			return false
		}
	}
	return true
}

// execCommand is the production process boundary: one argv, run without a shell,
// with both output streams relayed line by line and the run bounded by ctx. It
// hands back what each stream printed as well, because the git look-ups a run
// parses — rev-parse's sha and ls-remote's advertisement — read a command's
// whole output, and the relay is not where that output survives: it truncates
// every line at the frame cap and drops the rest.
//
// Both writers share one mutex, because os/exec copies stdout and stderr from
// two goroutines at once; without it two lines could be relayed out of order or
// a line split in the middle.
func execCommand(
	ctx context.Context,
	dir string,
	extraEnv []string,
	argv []string,
	emit emitter,
) (string, string, error) {
	if len(argv) == 0 {
		return "", "", errors.New("command argv is empty")
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), extraEnv...)

	var mu sync.Mutex
	lw := &lineWriter{mu: &mu, emit: emit, max: maxStreamLineChars}
	// Each stream is collected in full beside its relay: one copier goroutine
	// owns each buffer, so the buffers need none of the relay's locking, and
	// both are complete once Run has returned.
	var stdout, stderr bytes.Buffer
	cmd.Stdout = io.MultiWriter(&stdout, lw.withStream("stdout"))
	cmd.Stderr = io.MultiWriter(&stderr, lw.withStream("stderr"))

	err := cmd.Run()
	// Both writers are flushed before their buffered partial lines are reported:
	// a command whose last line carried no newline still has output worth
	// relaying.
	_ = lw.flushAll()

	if ctxErr := ctx.Err(); ctxErr != nil {
		return stdout.String(), stderr.String(), ctxErr
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return stdout.String(), stderr.String(), fmt.Errorf("exit status %d", exitErr.ExitCode())
		}
		return stdout.String(), stderr.String(), err
	}
	return stdout.String(), stderr.String(), nil
}

// lineWriter relays a command's output one line at a time. Each file descriptor
// gets its own streamWriter with its own partial-line buffer, so a line written
// to stdout without a newline is never joined to one written to stderr; the
// shared mutex serialises the emit calls that os/exec's two copier goroutines
// make.
type lineWriter struct {
	mu      *sync.Mutex
	emit    emitter
	max     int
	streams []*streamWriter
}

// withStream returns the view of the writer bound to one stream name. It is
// called once per file descriptor, before the command starts.
func (w *lineWriter) withStream(stream string) *streamWriter {
	sw := &streamWriter{parent: w, stream: stream}
	w.streams = append(w.streams, sw)
	return sw
}

// flushAll reports the buffered partial line of every stream, so a command whose
// last line carried no newline still has its output relayed.
func (w *lineWriter) flushAll() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, sw := range w.streams {
		if len(sw.buf) == 0 {
			continue
		}
		line := sw.takeLineLocked()
		w.emitLocked(sw.stream, line)
	}
	return nil
}

// emitLocked relays one line, trimmed of a carriage return and truncated to the
// line cap. It never returns an error to os/exec: a failed emit means the stream
// is gone, which the run's context reports, and a writer that returned an error
// would make the command look like it failed when it did not.
func (w *lineWriter) emitLocked(stream, line string) {
	line = strings.TrimSuffix(line, "\r")
	if w.max > 0 && len(line) > w.max {
		line = line[:w.max] + "…"
	}
	if w.emit == nil {
		return
	}
	_ = w.emit(stream, line)
}

// streamWriter is one file descriptor's view of the shared line writer, with its
// own buffer for the bytes of a line still being written. The parent's mutex
// guards the buffer as well as the emit call.
type streamWriter struct {
	parent *lineWriter
	stream string
	buf    []byte
	// truncated records that the line being written already reached the line
	// cap, so the rest of it is dropped until its newline arrives. Without it a
	// command that writes a long line — git's progress output uses a carriage
	// return and no newline, and a build can print an unbounded line — would
	// grow this buffer without bound; capping the buffer is what makes the line
	// cap protect memory and not only the frame.
	truncated bool
}

// Write relays every line p completed and buffers the rest of p up to the line
// cap. A returned count is always len(p): dropping bytes past the cap is a
// deliberate truncation, not a short write, and reporting it as an error would
// make the command look like it failed when it did not.
func (s *streamWriter) Write(p []byte) (int, error) {
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	n := len(p)
	for len(p) > 0 {
		idx := bytes.IndexByte(p, '\n')
		chunk := p
		if idx >= 0 {
			chunk = p[:idx]
		}
		s.appendLocked(chunk)
		if idx < 0 {
			break
		}
		s.parent.emitLocked(s.stream, s.takeLineLocked())
		p = p[idx+1:]
	}
	return n, nil
}

// appendLocked buffers one chunk of the line being written, keeping at most the
// line cap and dropping whatever is past it.
func (s *streamWriter) appendLocked(chunk []byte) {
	limit := s.parent.max
	if limit <= 0 {
		s.buf = append(s.buf, chunk...)
		return
	}
	room := limit - len(s.buf)
	if room <= 0 {
		if len(chunk) > 0 {
			s.truncated = true
		}
		return
	}
	if len(chunk) > room {
		chunk = chunk[:room]
		s.truncated = true
	}
	s.buf = append(s.buf, chunk...)
}

// takeLineLocked hands back the buffered line and resets the buffer for the
// next one, marking a line whose remainder was dropped at the cap.
func (s *streamWriter) takeLineLocked() string {
	line := string(s.buf)
	if s.truncated {
		line += "…"
	}
	s.buf = s.buf[:0]
	s.truncated = false
	return line
}
