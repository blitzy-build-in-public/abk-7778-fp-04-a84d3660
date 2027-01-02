package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// The deploy tests run the real git binary against a throwaway repository and
// bare remote laid out exactly like the simulated host's fixture: the checkout
// sits on commit 1 while the remote's main branch is at commit 2. Only the
// service-restart command is intercepted, because it is the one command the
// host running these tests does not have. One test instead answers every command
// a run issues from a scripted table, with no git binary and no repository at
// all, to prove the process boundary covers the whole run.

// gitEnv is the identity git needs to create commits in a throwaway repository.
var gitEnv = []string{
	"GIT_AUTHOR_NAME=Fleetview Test",
	"GIT_AUTHOR_EMAIL=test@fleetview.invalid",
	"GIT_COMMITTER_NAME=Fleetview Test",
	"GIT_COMMITTER_EMAIL=test@fleetview.invalid",
	"GIT_TERMINAL_PROMPT=0",
}

// runGit runs one git command in dir and returns its trimmed stdout.
func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), gitEnv...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s in %s: %v\n%s", strings.Join(args, " "), dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

// fixture is a bare remote with two commits, a working clone that pushes to it
// and a checkout sitting on the first commit.
type fixture struct {
	remote   string
	work     string
	checkout string
	first    string
	second   string
}

// commitAndPush lands a further commit on the remote's main branch from the
// working clone, which is the shape a deploy aimed at a commit the checkout has
// not fetched yet takes.
func (f fixture) commitAndPush(t *testing.T, body string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.work, "app.txt"), []byte(body), 0o600); err != nil {
		t.Fatalf("write app.txt: %v", err)
	}
	runGit(t, f.work, "commit", "-am", "release "+strings.TrimSpace(body))
	runGit(t, f.work, "push", "origin", "main")
	return runGit(t, f.work, "rev-parse", "HEAD")
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	root := t.TempDir()
	remote := filepath.Join(root, "demo.git")
	work := filepath.Join(root, "work")
	checkout := filepath.Join(root, "checkout")

	if err := os.MkdirAll(remote, 0o755); err != nil {
		t.Fatalf("mkdir remote: %v", err)
	}
	runGit(t, remote, "init", "--bare", "--initial-branch=main")

	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	runGit(t, work, "init", "--initial-branch=main")
	write := func(body string) {
		if err := os.WriteFile(filepath.Join(work, "app.txt"), []byte(body), 0o600); err != nil {
			t.Fatalf("write app.txt: %v", err)
		}
	}
	write("release 1\n")
	runGit(t, work, "add", "app.txt")
	runGit(t, work, "commit", "-m", "release 1")
	runGit(t, work, "remote", "add", "origin", remote)
	runGit(t, work, "push", "origin", "main")
	first := runGit(t, work, "rev-parse", "HEAD")

	write("release 2\n")
	runGit(t, work, "commit", "-am", "release 2")
	runGit(t, work, "push", "origin", "main")
	second := runGit(t, work, "rev-parse", "HEAD")

	runGit(t, root, "clone", remote, checkout)
	// The checkout starts where the snapshot was taken: commit 1, with the
	// remote's main already at commit 2.
	runGit(t, checkout, "reset", "--hard", first)
	if got := runGit(t, checkout, "rev-parse", "HEAD"); got != first {
		t.Fatalf("checkout HEAD = %s, want %s", got, first)
	}
	return fixture{remote: remote, work: work, checkout: checkout, first: first, second: second}
}

// composeTarget is a target over the fixture checkout whose restart is a compose
// action, which is the path every simulated host takes.
func (f fixture) composeTarget() config.DeploymentTarget {
	return config.DeploymentTarget{
		ID:          "1",
		RepoPath:    f.checkout,
		Remote:      "origin",
		Branch:      "main",
		ServiceKind: "compose",
		ServiceName: "demo",
		ComposeFile: filepath.Join(f.checkout, "docker-compose.yml"),
	}
}

// recorder captures the commands a deployer ran and the lines it relayed.
type recorder struct {
	mu      sync.Mutex
	argv    [][]string
	dirs    []string
	envs    [][]string
	lines   []string
	streams []string
	// failOn, when non-empty, makes any command whose argv[0] matches fail.
	failOn string
	// blockOn, when non-empty, makes a matching command wait for release.
	blockOn string
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func newRecorder() *recorder {
	return &recorder{entered: make(chan struct{}, 1), release: make(chan struct{})}
}

// exec is the injected process boundary: git commands run for real, the
// service-restart command is recorded instead of run. Every call is recorded in
// order with its argv, working directory and the extra environment it was
// handed, so a test can assert the exact vector and that no request text — and
// no credential — was in any of them. Like the production boundary it relays
// each line and hands back what the command printed, which is what the two git
// look-ups a run parses read.
func (r *recorder) exec(ctx context.Context, dir string, extraEnv []string, argv []string, emit emitter) (string, string, error) {
	r.calls.Add(1)
	r.mu.Lock()
	argvCopy := append([]string(nil), argv...)
	envCopy := append([]string(nil), extraEnv...)
	r.argv = append(r.argv, argvCopy)
	r.dirs = append(r.dirs, dir)
	r.envs = append(r.envs, envCopy)
	blockOn, failOn := r.blockOn, r.failOn
	r.mu.Unlock()

	line := func(stream, text string) error {
		if emit == nil {
			return nil
		}
		r.mu.Lock()
		r.lines = append(r.lines, text)
		r.streams = append(r.streams, stream)
		r.mu.Unlock()
		return nil
	}

	if len(argv) > 0 && argv[0] == "git" {
		return realGit(ctx, dir, argv, emit)
	}
	if blockOn != "" && len(argv) > 0 && argv[0] == blockOn {
		select {
		case r.entered <- struct{}{}:
		default:
		}
		select {
		case <-r.release:
		case <-ctx.Done():
			return "", "", ctx.Err()
		}
	}
	if failOn != "" && len(argv) > 0 && argv[0] == failOn {
		detail := argv[0] + ": failed to restart the service"
		_ = line("stderr", detail)
		return "", detail, errors.New("exit status 1")
	}
	ran := argv[0] + " ran"
	_ = line("stdout", ran)
	return ran, "", nil
}

// realGit runs one git command with both streams relayed and returned, exactly
// as the production boundary does.
func realGit(ctx context.Context, dir string, argv []string, emit emitter) (string, string, error) {
	if len(argv) == 0 || argv[0] != "git" {
		return "", "", errors.New("not a git command")
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), gitEnv...)
	var mu sync.Mutex
	lw := &lineWriter{mu: &mu, emit: emit, max: maxStreamLineChars}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = io.MultiWriter(&stdout, lw.withStream("stdout"))
	cmd.Stderr = io.MultiWriter(&stderr, lw.withStream("stderr"))
	err := cmd.Run()
	_ = lw.flushAll()
	if ctx.Err() != nil {
		return stdout.String(), stderr.String(), ctx.Err()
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

// argvFor returns the recorded commands whose argv[0] is name.
func (r *recorder) argvFor(name string) [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out [][]string
	for _, argv := range r.argv {
		if len(argv) > 0 && argv[0] == name {
			out = append(out, argv)
		}
	}
	return out
}

// recorded returns copies of every recorded command, working directory and
// environment in the order they were handed to the process boundary.
func (r *recorder) recorded() (argv [][]string, dirs []string, envs [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range r.argv {
		argv = append(argv, append([]string(nil), a...))
	}
	dirs = append([]string(nil), r.dirs...)
	for _, e := range r.envs {
		envs = append(envs, append([]string(nil), e...))
	}
	return argv, dirs, envs
}

// assertZeroCalls fails when the process boundary was reached at all. Every
// refusal in this file states calls == 0 with it: a refused request must leave
// the checkout exactly as the operator had it.
func assertZeroCalls(t *testing.T, rec *recorder) {
	t.Helper()
	if got := rec.calls.Load(); got != 0 {
		t.Errorf("%d commands ran for a refused request, want calls == 0 (argv: %v)", got, rec.allArgv())
	}
}

// allArgv returns every recorded command for an error message.
func (r *recorder) allArgv() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]string(nil), r.argv...)
}

// joinedCommandInput is every argument, working directory and environment
// variable the deployer handed to the process boundary, flattened into one
// string whose fields are separated by NUL: no path, argv word or env value
// here contains a NUL, so a match cannot span two fields.
func joinedCommandInput(t *testing.T, rec *recorder) string {
	t.Helper()
	argv, dirs, envs := rec.recorded()
	var parts []string
	for _, a := range argv {
		parts = append(parts, a...)
	}
	parts = append(parts, dirs...)
	for _, e := range envs {
		parts = append(parts, e...)
	}
	return strings.Join(parts, "\x00")
}

// sink is an emitter that records what a run relays.
type sink struct {
	mu      sync.Mutex
	lines   []string
	streams []string
}

func (c *sink) emit(stream, line string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, line)
	c.streams = append(c.streams, stream)
	return nil
}

func (c *sink) joined() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.lines, "\n")
}

// TestRunDeploysTheBranchHeadAndRestartsTheComposeService is the ordinary
// deploy: fetch the remote's main, reset the checkout to it, recreate the
// compose service, and report both shas.
func TestRunDeploysTheBranchHeadAndRestartsTheComposeService(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "req-1",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if result.Status != "succeeded" {
		t.Fatalf("status = %q, error = %q, want succeeded", result.Status, result.Error)
	}
	if result.FromSHA != fx.first || result.ToSHA != fx.second {
		t.Errorf("shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.first, fx.second)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.second {
		t.Errorf("checkout HEAD = %s, want %s after the deploy", got, fx.second)
	}
	body, err := os.ReadFile(filepath.Join(fx.checkout, "app.txt"))
	if err != nil {
		t.Fatalf("read app.txt: %v", err)
	}
	if string(body) != "release 2\n" {
		t.Errorf("app.txt = %q, want the second release", body)
	}

	restarts := rec.argvFor("docker")
	if len(restarts) != 1 {
		t.Fatalf("docker was run %d times, want 1 (commands: %v)", len(restarts), rec.argv)
	}
	// Every command the process boundary saw is the exact vector the
	// configuration implies (plan 0.4.3): the two git look-ups whose output the
	// run parses, the fetch of the resolved sha, the reset, and the restart
	// built from the target's own fields. git is handed the resolved commit sha
	// and never the configured branch name.
	argvs, dirs, envs := rec.recorded()
	wantArgv := [][]string{
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"git", "ls-remote", "--heads", "--tags", "origin"},
		{"git", "fetch", "--prune", "origin", fx.second},
		{"git", "rev-parse", "--verify", "--end-of-options", "FETCH_HEAD^{commit}"},
		{"git", "reset", "--hard", fx.second},
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"docker", "compose", "-f", target.ComposeFile, "up", "-d", "--no-deps", "demo"},
	}
	if len(argvs) != len(wantArgv) {
		t.Fatalf("recorded %d commands, want %d: %v", len(argvs), len(wantArgv), argvs)
	}
	for i := range wantArgv {
		if !slices.Equal(argvs[i], wantArgv[i]) {
			t.Errorf("command %d argv = %v, want %v", i, argvs[i], wantArgv[i])
		}
	}
	// The restart is the last thing the run does.
	if last := argvs[len(argvs)-1]; len(last) == 0 || last[0] != "docker" {
		t.Errorf("last command = %v, want the service restart", last)
	}
	// Each git command that reaches the repository carries git's no-prompt
	// switch and nothing else; the reset and the restart carry no extra
	// environment. No token, credential or request value reaches a command.
	noPrompt := []string{"GIT_TERMINAL_PROMPT=0"}
	wantEnv := [][]string{noPrompt, noPrompt, noPrompt, noPrompt, nil, noPrompt, nil}
	for i, want := range wantEnv {
		if !slices.Equal(envs[i], want) {
			t.Errorf("command %d env = %v, want %v", i, envs[i], want)
		}
	}
	// Every command ran in the configured checkout.
	for i, dir := range dirs {
		if dir != fx.checkout {
			t.Errorf("command %d ran in %q, want the configured repo_path %q", i, dir, fx.checkout)
		}
	}
	// The relayed output names the resolution, the fetch of the resolved sha,
	// the reset and the restart — never the branch name (plan 0.4.3).
	text := lines.joined()
	for _, want := range []string{
		"+ git ls-remote --heads --tags origin",
		"+ git fetch --prune origin " + fx.second,
		"+ git reset --hard " + fx.second,
		"+ docker compose",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("relayed output does not contain %q:\n%s", want, text)
		}
	}
	for _, argv := range rec.argv {
		if strings.Contains(strings.Join(argv, " "), "main") {
			t.Errorf("argv %v carries the configured branch name; only the resolved sha reaches git", argv)
		}
	}
}

// TestRollbackRedeploysAPreviouslyLandedCommit checks the rollback path: the
// checkout moves back to the recorded commit and the service is restarted again.
func TestRollbackRedeploysAPreviouslyLandedCommit(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	// Land commit 2 first, then roll back to commit 1.
	if _, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "deploy-1",
	}, (&sink{}).emit); err != nil {
		t.Fatalf("Run: %v", err)
	}
	lines := &sink{}
	result, err := d.Rollback(context.Background(), target, fx.first, DeployRequest{
		TargetID: "1", RequestID: "rollback-1",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if result.Status != "succeeded" {
		t.Fatalf("status = %q, error = %q, want succeeded", result.Status, result.Error)
	}
	if result.FromSHA != fx.second || result.ToSHA != fx.first {
		t.Errorf("shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.second, fx.first)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want %s after the rollback", got, fx.first)
	}
	if restarts := rec.argvFor("docker"); len(restarts) != 2 {
		t.Errorf("docker was run %d times, want 2 (one per run)", len(restarts))
	}
}

// TestRollbackRefusesANonSha checks that a rollback target is validated before
// any git command runs.
func TestRollbackRefusesANonSha(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	for _, sha := range []string{"", "main", "HEAD", strings.Repeat("A", 40), fx.first[:39], fx.first + "0"} {
		_, err := d.Rollback(context.Background(), target, sha, DeployRequest{
			TargetID: "1", RequestID: "rb-" + sha,
		}, (&sink{}).emit)
		if err == nil {
			t.Fatalf("Rollback(%q) succeeded, want an invalid_payload refusal", sha)
		}
		code, ok := DeployCode(err)
		if !ok || code != CodeInvalidPayload {
			t.Errorf("Rollback(%q) code = %q (%v), want %q", sha, code, ok, CodeInvalidPayload)
		}
	}
	assertZeroCalls(t, rec)
}

// TestRunIsIdempotentPerRequestID checks the retry contract: a request id the
// host already finished answers with the recorded result and runs nothing.
func TestRunIsIdempotentPerRequestID(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	req := DeployRequest{TargetID: "1", RequestID: "same-request"}
	first, err := d.Run(context.Background(), target, req, (&sink{}).emit)
	if err != nil {
		t.Fatalf("first Run: %v", err)
	}
	if !first.Succeeded() {
		t.Fatalf("first run failed: %+v", first)
	}
	callsAfterFirst := rec.calls.Load()

	second, err := d.Run(context.Background(), target, req, (&sink{}).emit)
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if second != first {
		t.Errorf("replayed result = %+v, want %+v", second, first)
	}
	if got := rec.calls.Load(); got != callsAfterFirst {
		t.Errorf("%d commands ran for the replayed request, want none", got-callsAfterFirst)
	}
	if got := len(rec.argvFor("docker")); got != 1 {
		t.Errorf("the service was restarted %d times, want 1", got)
	}
}

// TestRunRefusesWhileAnotherRunHoldsTheSlot checks the busy refusal: one run at
// a time on a host, and the refused request leaves no trace.
func TestRunRefusesWhileAnotherRunHoldsTheSlot(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	rec.blockOn = "docker"
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	done := make(chan error, 1)
	go func() {
		_, err := d.Run(context.Background(), target, DeployRequest{
			TargetID: "1", RequestID: "run-a",
		}, (&sink{}).emit)
		done <- err
	}()

	select {
	case <-rec.entered:
	case <-time.After(waitFor):
		t.Fatal("the first run never reached the restart command")
	}

	_, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "run-b",
	}, (&sink{}).emit)
	if err == nil {
		t.Fatal("the second run was accepted while the first held the slot")
	}
	code, ok := DeployCode(err)
	if !ok || code != CodeBusy {
		t.Errorf("second run code = %q (%v), want %q", code, ok, CodeBusy)
	}

	close(rec.release)
	if err := <-done; err != nil {
		t.Fatalf("first run: %v", err)
	}

	// The slot is free again.
	if _, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "run-b",
	}, (&sink{}).emit); err != nil {
		t.Fatalf("run after the first finished: %v", err)
	}
}

// TestSystemdTargetWithoutSystemctlFailsBeforeAnyGitWork checks plan 0.4.3's
// ordering: the refusal comes before the checkout is touched.
func TestSystemdTargetWithoutSystemctlFailsBeforeAnyGitWork(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	target.ServiceKind = "systemd"
	target.ServiceName = "fleetview-demo"
	target.ComposeFile = ""

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "systemd-1",
	}, (&sink{}).emit)
	code, ok := DeployCode(err)
	if !ok || code != CodeSystemdUnavailable {
		t.Fatalf("code = %q (%v) with result %+v, want %q", code, ok, result, CodeSystemdUnavailable)
	}
	if !strings.Contains(err.Error(), CodeSystemdUnavailable) {
		t.Errorf("error text = %q, want it to name %q", err.Error(), CodeSystemdUnavailable)
	}
	assertZeroCalls(t, rec)
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want it left at %s", got, fx.first)
	}
}

// TestDeployerFailsClosedWithoutASystemdProbe checks the probe-less and
// zero-value deployer: a nil probe reads as "systemd is not available" (plan
// 0.4.3's fail-closed direction), so a systemd target is refused with
// systemd_unavailable before any command runs.
func TestDeployerFailsClosedWithoutASystemdProbe(t *testing.T) {
	rec := newRecorder()
	d := NewDeployer(nil, nil, nil)
	d.exec = rec.exec
	if d.logger() == nil {
		t.Error("a deployer built without a logger has no logger to fall back on")
	}

	target := config.DeploymentTarget{
		ID: "1", RepoPath: "/srv/app", Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "nginx.service",
	}
	_, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "nil-probe",
	}, nil)
	if code, ok := DeployCode(err); !ok || code != CodeSystemdUnavailable {
		t.Errorf("code = %q (%v) with error %v, want %q", code, ok, err, CodeSystemdUnavailable)
	}
	assertZeroCalls(t, rec)

	// A zero-value deployer answers the same way, and its default process
	// boundary is the production one rather than nil.
	var zero Deployer
	if zero.systemdAvailable() {
		t.Error("a zero-value deployer reports systemd as available")
	}
	if zero.logger() == nil {
		t.Error("a zero-value deployer has no logger to fall back on")
	}
	if zero.execFn() == nil {
		t.Error("a zero-value deployer has no process boundary")
	}
	_, err = zero.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "zero-value",
	}, nil)
	if code, ok := DeployCode(err); !ok || code != CodeSystemdUnavailable {
		t.Errorf("zero-value code = %q (%v) with error %v, want %q", code, ok, err, CodeSystemdUnavailable)
	}
}

// TestSystemdTargetRestartsWithSystemctl checks the other service kind's argv.
func TestSystemdTargetRestartsWithSystemctl(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	target.ServiceKind = "systemd"
	target.ServiceName = "fleetview-demo"
	target.ComposeFile = ""
	rec.failOn = "systemctl"

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return true })
	d.exec = rec.exec

	// The restart fails: the run is a failed result naming both shas, because the
	// commit did land.
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "systemd-2",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for a failed restart: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("status = %q, want failed", result.Status)
	}
	if result.FromSHA != fx.first {
		t.Errorf("from_sha = %q, want the pre-deploy commit %q kept as the rollback target", result.FromSHA, fx.first)
	}
	if result.ToSHA != fx.second {
		t.Errorf("to_sha = %q, want %q (the commit landed before the restart failed)", result.ToSHA, fx.second)
	}
	if !strings.Contains(result.Error, "systemctl") {
		t.Errorf("error = %q, want it to name the failed command", result.Error)
	}
	restarts := rec.argvFor("systemctl")
	if len(restarts) != 1 || strings.Join(restarts[0], " ") != "systemctl restart fleetview-demo" {
		t.Errorf("restart argv = %v, want [systemctl restart fleetview-demo]", restarts)
	}

	// With the restart working, the same target succeeds.
	rec.mu.Lock()
	rec.failOn = ""
	rec.mu.Unlock()
	result, err = d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "systemd-3",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.FromSHA != fx.second || result.ToSHA != fx.second {
		t.Errorf("shas = %s -> %s, want %s (already there)", result.FromSHA, result.ToSHA, fx.second)
	}
}

// TestRunDeploysANamedRevisionOrFullSha checks the two non-empty revision forms:
// a branch name is fetched from the remote and resolved there, and a full sha
// already in the object store is landed directly.
func TestRunDeploysANamedRevisionOrFullSha(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	// A full sha: commit 1 is an ancestor of the checkout's original HEAD, so it
	// is present and the deploy moves to it without a fetch of the commit.
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: fx.first, RequestID: "rev-sha",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run(sha): %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("Run(sha) = %+v, want succeeded", result)
	}
	if result.ToSHA != fx.first {
		t.Errorf("to_sha = %q, want %q", result.ToSHA, fx.first)
	}

	// A branch name: the remote's main is commit 2, which the checkout has not
	// got as a branch head any more after the reset, so it is fetched.
	result, err = d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: "main", RequestID: "rev-branch",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run(branch): %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("Run(branch) = %+v, want succeeded", result)
	}
	if result.FromSHA != fx.first || result.ToSHA != fx.second {
		t.Errorf("shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.first, fx.second)
	}

	// A tag: tag commit 1 and deploy the tag name.
	runGit(t, fx.checkout, "tag", "v1.0.0", fx.first)
	runGit(t, fx.checkout, "push", "origin", "v1.0.0")
	result, err = d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: "v1.0.0", RequestID: "rev-tag",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run(tag): %v", err)
	}
	if !result.Succeeded() || result.ToSHA != fx.first {
		t.Errorf("Run(tag) = %+v, want success at %s", result, fx.first)
	}
}

// TestRunResolvesBranchAndTagNamesWithoutGivingTheRefToGit checks plan 0.4.3's
// ref contract: a requested branch, a requested annotated tag and the target's
// configured branch are each resolved in the agent against the remote's
// advertisement, and every command at the process boundary carries only the
// resolved commit sha — never the ref name that was asked for.
func TestRunResolvesBranchAndTagNamesWithoutGivingTheRefToGit(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	const (
		branchName = "feature/deploy-ref"
		tagName    = "release/deploy-tag"
	)
	runGit(t, fx.checkout, "branch", branchName, fx.second)
	runGit(t, fx.checkout, "push", "origin", branchName)
	runGit(t, fx.checkout, "tag", "-a", tagName, "-m", "release 1", fx.first)
	runGit(t, fx.checkout, "push", "origin", tagName)
	tagObjSHA := runGit(t, fx.checkout, "rev-parse", tagName)

	target := fx.composeTarget()
	configuredBranch := target
	configuredBranch.Branch = branchName
	configuredSHA := target
	configuredSHA.Branch = fx.first
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	cases := []struct {
		name     string
		revision string
		target   config.DeploymentTarget
		want     string
	}{
		{name: "branch", revision: branchName, target: target, want: fx.second},
		{name: "annotated-tag", revision: tagName, target: target, want: fx.first},
		{name: "configured-branch", revision: "", target: configuredBranch, want: fx.second},
		{name: "configured-sha", revision: "", target: configuredSHA, want: fx.first},
	}
	lines := &sink{}
	for _, tc := range cases {
		result, err := d.Run(context.Background(), tc.target, DeployRequest{
			TargetID: "1", Revision: tc.revision, RequestID: "resolve-" + tc.name,
		}, lines.emit)
		if err != nil {
			t.Fatalf("Run(%s): %v", tc.name, err)
		}
		if !result.Succeeded() {
			t.Fatalf("Run(%s) = %+v, want succeeded", tc.name, result)
		}
		if result.ToSHA != tc.want {
			t.Errorf("Run(%s) to_sha = %q, want %q", tc.name, result.ToSHA, tc.want)
		}
	}

	rec.mu.Lock()
	argvs := append([][]string(nil), rec.argv...)
	rec.mu.Unlock()
	for _, argv := range argvs {
		joined := strings.Join(argv, " ")
		for _, ref := range []string{branchName, tagName} {
			if strings.Contains(joined, ref) {
				t.Errorf("argv %v carries the ref name %q; only the resolved sha may reach git", argv, ref)
			}
		}
	}
	text := lines.joined()
	for _, want := range []string{
		"+ git ls-remote --heads --tags origin",
		"+ git fetch --prune origin " + fx.second,
		// An annotated tag is fetched by its own advertised tag-object sha; the
		// peeled commit is what the reset lands on.
		"+ git fetch --prune origin " + tagObjSHA,
		"+ git reset --hard " + fx.first,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("relayed output does not contain %q:\n%s", want, text)
		}
	}
	for _, ref := range []string{branchName, tagName} {
		if strings.Contains(text, ref) {
			t.Errorf("relayed output carries the ref name %q:\n%s", ref, text)
		}
	}
}

// TestRunRedactsRemoteCredentialsFromRelayedOutput checks a remote URL that
// embeds credentials: the real URL reaches git in argv, while every line
// relayed to the stream — the agent's own command echoes and a command's output
// quoting the remote — shows the userinfo redacted, because those lines become
// the deployment's persisted output excerpt.
func TestRunRedactsRemoteCredentialsFromRelayedOutput(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	const secret = "secret-deploy-token"
	target := fx.composeTarget()
	target.Remote = "file://alice:" + secret + "@" + fx.remote
	redacted := "file://***@" + fx.remote

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = func(ctx context.Context, dir string, extraEnv []string, argv []string, emit emitter) (string, string, error) {
		// git repeats the URL it talked to in its own messages; this stands in
		// for such a line, carrying the configured remote verbatim.
		if emit != nil {
			_ = emit("stderr", "From "+target.Remote)
		}
		return rec.exec(ctx, dir, extraEnv, argv, emit)
	}

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "redact-success",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.ToSHA != fx.second {
		t.Errorf("to_sha = %q, want %q", result.ToSHA, fx.second)
	}

	text := lines.joined()
	for _, want := range []string{
		"+ git ls-remote --heads --tags " + redacted,
		"+ git fetch --prune " + redacted + " " + fx.second,
		"From " + redacted,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("relayed output does not contain %q:\n%s", want, text)
		}
	}
	for _, leak := range []string{secret, "alice:"} {
		if strings.Contains(text, leak) {
			t.Errorf("relayed output leaks %q:\n%s", leak, text)
		}
	}
	// The real remote, credential included, is what git was given.
	sawRawRemote := false
	for _, argv := range rec.argv {
		if strings.Contains(strings.Join(argv, " "), target.Remote) {
			sawRawRemote = true
		}
	}
	if !sawRawRemote {
		t.Errorf("git never received the configured remote; argv = %v", rec.argv)
	}
}

// TestRunRedactsRemoteCredentialsFromFailureText checks the failure path: an
// unreachable remote with an embedded credential produces a failed result whose
// error names the remote redacted and never carries the secret.
func TestRunRedactsRemoteCredentialsFromFailureText(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	const (
		secret   = "token-at-least-7-chars"
		redacted = "https://***@127.0.0.1:1/repo.git"
	)
	target := fx.composeTarget()
	// Port 1 is closed, so the connection is refused at once.
	target.Remote = "https://alice:" + secret + "@127.0.0.1:1/repo.git"

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "redact-failure",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for an unreachable remote: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("status = %q, want failed", result.Status)
	}
	if result.FromSHA != fx.first {
		t.Errorf("from_sha = %q, want %q", result.FromSHA, fx.first)
	}
	if !strings.Contains(result.Error, redacted) {
		t.Errorf("error = %q, want it to name the remote as %q", result.Error, redacted)
	}
	for _, leak := range []string{secret, "alice:"} {
		if strings.Contains(result.Error, leak) {
			t.Errorf("error text leaks %q: %q", leak, result.Error)
		}
	}
	text := lines.joined()
	if !strings.Contains(text, "+ git ls-remote --heads --tags "+redacted) {
		t.Errorf("relayed output does not contain the redacted ls-remote echo:\n%s", text)
	}
	for _, leak := range []string{secret, "alice:"} {
		if strings.Contains(text, leak) {
			t.Errorf("relayed output leaks %q:\n%s", leak, text)
		}
	}
	if got := len(rec.argvFor("docker")); got != 0 {
		t.Errorf("the service was restarted %d times for an unreachable remote, want 0", got)
	}
}

// TestRunFailsWhenTheRequestedRevisionDoesNotExist checks that a deploy aimed
// at a name the remote does not advertise ends as a failed result with the
// checkout untouched and the name still in this process: a revision that is a
// valid ref name but names nothing is resolved against the advertisement, never
// handed to git (plan 0.4.3). A short sha is the same case — git's abbreviation
// rules do not apply here; only a full 40-hex sha is taken as a commit.
func TestRunFailsWhenTheRequestedRevisionDoesNotExist(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	for _, revision := range []string{"does-not-exist", "abcdef", "release-1.0"} {
		lines := &sink{}
		result, err := d.Run(context.Background(), target, DeployRequest{
			TargetID: "1", Revision: revision, RequestID: "rev-missing-" + revision,
		}, lines.emit)
		if err != nil {
			t.Fatalf("Run(%q) returned a protocol error for an unknown ref: %v", revision, err)
		}
		if result.Status != "failed" {
			t.Fatalf("Run(%q) status = %q, want failed", revision, result.Status)
		}
		if result.FromSHA != fx.first {
			t.Errorf("Run(%q) from_sha = %q, want %q", revision, result.FromSHA, fx.first)
		}
		if result.ToSHA != "" {
			t.Errorf("Run(%q) to_sha = %q, want empty for a run that landed nothing", revision, result.ToSHA)
		}
		if result.Error == "" {
			t.Errorf("Run(%q) carries no error text", revision)
		}
		if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
			t.Errorf("Run(%q) left checkout HEAD = %s, want %s", revision, got, fx.first)
		}
		for _, argv := range rec.allArgv() {
			if joined := strings.Join(argv, " "); strings.Contains(joined, revision) {
				t.Errorf("argv %v carries the unresolved revision %q", argv, revision)
			}
		}
	}
	if got := len(rec.argvFor("docker")); got != 0 {
		t.Errorf("the service was restarted %d times for a failed fetch, want 0", got)
	}
}

// TestRevisionsOutsideTheGrammarAreRefused checks the request-side validation:
// nothing that could reach git as an option or a revision expression is
// accepted.
func TestRevisionsOutsideTheGrammarAreRefused(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	bad := []string{
		"-x",
		"--upload-pack=touch /tmp/pwned",
		"a..b",
		"main@{0}",
		"refs//heads/main",
		"main/",
		"main.",
		"main.lock",
		"branch name",
		"main;rm -rf /",
		"$(id)",
		"HEAD~1",
		"HEAD^",
		"refs/heads/main:refs/heads/other",
		"*.go",
		"a?b",
		"a[b",
		"a\nb",
		"@",
		strings.Repeat("a", maxRevisionLength+1),
	}
	for _, revision := range bad {
		_, err := d.Run(context.Background(), target, DeployRequest{
			TargetID: "1", Revision: revision, RequestID: "bad-" + revision,
		}, (&sink{}).emit)
		if err == nil {
			t.Fatalf("Run(revision=%q) was accepted", revision)
		}
		code, ok := DeployCode(err)
		if !ok || code != CodeInvalidPayload {
			t.Errorf("Run(revision=%q) code = %q (%v), want %q", revision, code, ok, CodeInvalidPayload)
		}
	}
	assertZeroCalls(t, rec)
}

// TestRunRequiresARequestID checks that a run with no request id is refused
// rather than performed without an idempotency key.
func TestRunRequiresARequestID(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	_, err := d.Run(context.Background(), target, DeployRequest{TargetID: "1"}, (&sink{}).emit)
	code, ok := DeployCode(err)
	if !ok || code != CodeInvalidPayload {
		t.Fatalf("code = %q (%v), want %q", code, ok, CodeInvalidPayload)
	}
	assertZeroCalls(t, rec)
}

// TestLookupAndSetTargets checks the target table the router resolves a request
// against.
func TestLookupAndSetTargets(t *testing.T) {
	a := config.DeploymentTarget{ID: "1", RepoPath: "/srv/app", Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo", ComposeFile: "/srv/app/docker-compose.yml"}
	b := config.DeploymentTarget{ID: "2", RepoPath: "/srv/other", Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "other"}
	d := NewDeployer([]config.DeploymentTarget{a}, quietLogger(), func() bool { return true })

	got, ok := d.Lookup("1")
	if !ok || got != a {
		t.Errorf("Lookup(1) = %+v (%v), want %+v", got, ok, a)
	}
	if _, ok := d.Lookup("2"); ok {
		t.Error("Lookup(2) found a target that is not configured")
	}
	d.SetTargets([]config.DeploymentTarget{b})
	if _, ok := d.Lookup("1"); ok {
		t.Error("Lookup(1) still finds the replaced target")
	}
	if got, ok := d.Lookup("2"); !ok || got != b {
		t.Errorf("Lookup(2) after SetTargets = %+v (%v), want %+v", got, ok, b)
	}
}

// TestRestartArgvRefusesUnsafeFields checks the argv guard on the configured
// fields, which a pushed configuration passes through.
func TestRestartArgvRefusesUnsafeFields(t *testing.T) {
	cases := []config.DeploymentTarget{
		{ServiceKind: "systemd", ServiceName: "--now"},
		{ServiceKind: "systemd", ServiceName: "unit name"},
		{ServiceKind: "systemd", ServiceName: ""},
		{ServiceKind: "compose", ServiceName: "-x", ComposeFile: "/srv/app/docker-compose.yml"},
		{ServiceKind: "compose", ServiceName: "demo", ComposeFile: "relative/compose.yml"},
		{ServiceKind: "compose", ServiceName: "demo"},
		{ServiceKind: "k8s", ServiceName: "demo"},
	}
	for _, target := range cases {
		if argv, err := restartArgv(target); err == nil {
			t.Errorf("restartArgv(%+v) = %v, want a refusal", target, argv)
		}
	}
}

// TestDeployRestartArgvIsBuiltFromConfiguredFieldsAlone pins the exact restart
// vectors (plan 0.4.3): the systemd form is one fixed verb and the configured
// unit, the compose form one fixed verb set and the configured file and
// service. Nothing a request carries can appear in either.
func TestDeployRestartArgvIsBuiltFromConfiguredFieldsAlone(t *testing.T) {
	cases := []struct {
		name   string
		target config.DeploymentTarget
		want   []string
	}{
		{
			name:   "systemd",
			target: config.DeploymentTarget{ServiceKind: "systemd", ServiceName: "nginx.service"},
			want:   []string{"systemctl", "restart", "nginx.service"},
		},
		{
			name: "compose",
			target: config.DeploymentTarget{
				ServiceKind: "compose", ServiceName: "app", ComposeFile: "/srv/app/docker-compose.yml",
			},
			want: []string{
				"docker", "compose", "-f", "/srv/app/docker-compose.yml", "up", "-d", "--no-deps", "app",
			},
		},
	}
	for _, tc := range cases {
		argv, err := restartArgv(tc.target)
		if err != nil {
			t.Fatalf("restartArgv(%s): %v", tc.name, err)
		}
		if !slices.Equal(argv, tc.want) {
			t.Errorf("restartArgv(%s) = %v, want %v", tc.name, argv, tc.want)
		}
	}
}

// TestDeployRequestSuppliedTextNeverReachesAnyArgv proves plan 0.4.3 at the
// process boundary: the only request-side values a run has are the target id,
// the revision and the request id. The revision names a branch the remote
// advertises — it is resolved here against the advertisement and only the
// commit sha reaches git — and the request id, which carries shell
// metacharacters, reaches nothing at all. Joining every argument, working
// directory and environment variable the deployer handed to a command and
// scanning the whole string covers each of them at once.
func TestDeployRequestSuppliedTextNeverReachesAnyArgv(t *testing.T) {
	fx := newFixture(t)
	const branchName = "feature/hostile-request"
	runGit(t, fx.checkout, "branch", branchName, fx.second)
	runGit(t, fx.checkout, "push", "origin", branchName)

	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	const hostileID = "req-1;$(id)&&|`touch /tmp/pwned`"
	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: branchName, RequestID: hostileID,
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.ToSHA != fx.second {
		t.Errorf("to_sha = %q, want %q (the branch's commit)", result.ToSHA, fx.second)
	}

	all := joinedCommandInput(t, rec)
	for _, banned := range []string{
		";", "&&", "|", "$(", "`", "\n", "/tmp/pwned", branchName, hostileID,
	} {
		if strings.Contains(all, banned) {
			t.Errorf("a command input carries %q: %v", banned, rec.allArgv())
		}
	}
	// The ref name and the request id reach neither the commands nor the output
	// the operator sees.
	text := lines.joined()
	for _, leak := range []string{branchName, hostileID, "/tmp/pwned"} {
		if strings.Contains(text, leak) {
			t.Errorf("relayed output carries %q:\n%s", leak, text)
		}
	}
}

// TestDeployRunIgnoresTargetFieldsInTheRequestPayload proves the same property
// across the control channel's trust boundary: a deploy.run payload may name
// the configured target id, a revision and a request id, and nothing else. A
// payload that also spells out a repository path, a unit, a compose file or a
// service name is read for those three fields only, so the run still executes
// the vector the configuration implies. The measurement is the recorded argv:
// it is the configuration's, and none of the extra values is in it.
func TestDeployRunIgnoresTargetFieldsInTheRequestPayload(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	deployer := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	deployer.exec = rec.exec
	h := newHarness(t, RouterOptions{Deployer: deployer}, "")

	payload := `{"op":"deploy.run","target_id":1,"revision":null,"request_id":"req-hostile",` +
		`"repo_path":"/evil-repo-root","unit":"evil.service","compose_file":"/evil-compose.yml",` +
		`"service_name":"evil-service","branch":"evil-branch"}`
	h.send(Frame{
		Type:     TypeStreamOpen,
		StreamID: "dep-hostile",
		Payload:  json.RawMessage(payload),
	})

	var (
		result DeployResult
		ended  bool
	)
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) && !ended {
		f := h.nextForStream("dep-hostile")
		switch f.Type {
		case TypeStreamData:
			var frame struct {
				Status  string `json:"status"`
				FromSHA string `json:"from_sha"`
				ToSHA   string `json:"to_sha"`
				Error   string `json:"error"`
			}
			if err := json.Unmarshal(f.Payload, &frame); err != nil {
				t.Fatalf("decode stream.data %s: %v", f.Payload, err)
			}
			if frame.Status != "" {
				result = DeployResult{
					Status: frame.Status, FromSHA: frame.FromSHA, ToSHA: frame.ToSHA, Error: frame.Error,
				}
			}
		case TypeStreamEnd:
			ended = true
		default:
			t.Fatalf("unexpected %s frame: %+v", f.Type, f.Error)
		}
	}
	if !ended {
		t.Fatal("the deploy stream never ended")
	}
	if result.Status != "succeeded" {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.FromSHA != fx.first || result.ToSHA != fx.second {
		t.Errorf("result shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.first, fx.second)
	}

	argvs, _, _ := rec.recorded()
	wantArgv := [][]string{
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"git", "ls-remote", "--heads", "--tags", "origin"},
		{"git", "fetch", "--prune", "origin", fx.second},
		{"git", "rev-parse", "--verify", "--end-of-options", "FETCH_HEAD^{commit}"},
		{"git", "reset", "--hard", fx.second},
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"docker", "compose", "-f", target.ComposeFile, "up", "-d", "--no-deps", "demo"},
	}
	if len(argvs) != len(wantArgv) {
		t.Fatalf("recorded %d commands, want %d: %v", len(argvs), len(wantArgv), argvs)
	}
	for i := range wantArgv {
		if !slices.Equal(argvs[i], wantArgv[i]) {
			t.Errorf("command %d argv = %v, want %v", i, argvs[i], wantArgv[i])
		}
	}
	all := joinedCommandInput(t, rec)
	for _, hostile := range []string{
		"/evil-repo-root", "evil.service", "/evil-compose.yml", "evil-service", "evil-branch",
	} {
		if strings.Contains(all, hostile) {
			t.Errorf("a command input carries the request payload's %q: %v", hostile, argvs)
		}
	}
}

// TestDeployFailedRestartKeepsThePreDeployCommitAsTheRollbackTarget checks what
// a failed restart leaves behind (plan 0.10.2 row 7): the run is a failed
// result naming the failed command, the commit it landed is recorded as to_sha,
// the commit it started from is still from_sha — the rollback target — and
// rolling back to that sha puts the checkout there and restarts the service.
func TestDeployFailedRestartKeepsThePreDeployCommitAsTheRollbackTarget(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	rec.failOn = "docker"
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "restart-fails",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for a failed restart: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("status = %q, want failed", result.Status)
	}
	if result.FromSHA != fx.first {
		t.Errorf("from_sha = %q, want the pre-deploy commit %q kept as the rollback target", result.FromSHA, fx.first)
	}
	if result.ToSHA != fx.second {
		t.Errorf("to_sha = %q, want %q (the commit landed before the restart failed)", result.ToSHA, fx.second)
	}
	if !strings.Contains(result.Error, "docker") {
		t.Errorf("error = %q, want it to name the failed restart", result.Error)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.second {
		t.Fatalf("checkout HEAD = %s, want %s after the reset", got, fx.second)
	}

	rec.mu.Lock()
	rec.failOn = ""
	rec.mu.Unlock()

	rb, err := d.Rollback(context.Background(), target, result.FromSHA, DeployRequest{
		TargetID: "1", RequestID: "rollback-after-failure",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Rollback to the pre-deploy commit: %v", err)
	}
	if !rb.Succeeded() {
		t.Fatalf("rollback = %+v, want succeeded", rb)
	}
	if rb.FromSHA != result.ToSHA || rb.ToSHA != result.FromSHA {
		t.Errorf("rollback shas = %s -> %s, want %s -> %s (the old from_sha)",
			rb.FromSHA, rb.ToSHA, result.ToSHA, result.FromSHA)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want %s after the rollback", got, fx.first)
	}
	if got := len(rec.argvFor("docker")); got != 2 {
		t.Errorf("the restart ran %d times, want 2 (the failed deploy and the rollback)", got)
	}
}

// TestDeployRunCancellationStopsTheCommandAndReleasesTheSlot checks the
// stream-close path: cancelling the run's context returns from the blocked
// command at once, the run reports a cancellation the caller can match with
// errors.Is, the result records the commit the run started from, and the single
// deploy slot is free for the next request.
func TestDeployRunCancellationStopsTheCommandAndReleasesTheSlot(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	rec.blockOn = "docker"
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		result DeployResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := d.Run(ctx, target, DeployRequest{
			TargetID: "1", RequestID: "cancelled-1",
		}, (&sink{}).emit)
		done <- outcome{result: result, err: err}
	}()

	select {
	case <-rec.entered:
	case <-time.After(waitFor):
		t.Fatal("the run never reached the restart command")
	}
	cancel()

	select {
	case out := <-done:
		if !errors.Is(out.err, context.Canceled) {
			t.Errorf("Run error = %v, want a cancellation matching context.Canceled", out.err)
		}
		if out.result.Status != "failed" {
			t.Errorf("result = %+v, want a failed result for a cancelled run", out.result)
		}
		if out.result.FromSHA != fx.first {
			t.Errorf("from_sha = %q, want %q", out.result.FromSHA, fx.first)
		}
	case <-time.After(waitFor):
		t.Fatal("Run did not return after its context was cancelled")
	}

	// The slot is free again, and a run with a fresh request id proceeds.
	rec.mu.Lock()
	rec.blockOn = ""
	rec.mu.Unlock()
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "after-cancel",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run after a cancelled run: %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
}

// TestDeployRunLandsACommitTheCheckoutHasNotFetchedYet covers the ordinary
// case of a deploy aimed at a commit the local object store does not have: the
// first resolution fails, a plain fetch brings the remote's refs in, and the
// commit is resolved and landed from there.
func TestDeployRunLandsACommitTheCheckoutHasNotFetchedYet(t *testing.T) {
	fx := newFixture(t)
	third := fx.commitAndPush(t, "release 3\n")

	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: third, RequestID: "sha-not-local",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run(sha the checkout has not fetched): %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.FromSHA != fx.first || result.ToSHA != third {
		t.Errorf("shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, fx.first, third)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != third {
		t.Errorf("checkout HEAD = %s, want %s", got, third)
	}
	argvs, _, _ := rec.recorded()
	// The plain fetch is what brings the commit in: the look-up just before it
	// finds the commit missing from the object store, so the fetch is recorded
	// after that first resolution attempt and before every command that names
	// the sha or resets the checkout.
	plainFetch := -1
	for i, argv := range argvs {
		if slices.Equal(argv, []string{"git", "fetch", "--prune", "origin"}) {
			plainFetch = i
			break
		}
	}
	if plainFetch < 0 {
		t.Fatalf("no plain fetch was recorded: %v", argvs)
	}
	if plainFetch == 0 || !slices.Equal(argvs[plainFetch-1],
		[]string{"git", "rev-parse", "--verify", "--end-of-options", third + "^{commit}"}) {
		t.Errorf("commands before the plain fetch = %v, want the look-up that found the commit missing",
			argvs[:plainFetch])
	}
	for i, argv := range argvs {
		joined := strings.Join(argv, " ")
		fetchesOrResetsTheCommit := strings.HasPrefix(joined, "git reset") ||
			(strings.HasPrefix(joined, "git fetch") && slices.Contains(argv, third))
		if fetchesOrResetsTheCommit && i < plainFetch {
			t.Errorf("command %d (%v) acts on the commit before the plain fetch at %d: %v",
				i, argv, plainFetch, argvs)
		}
		if strings.Contains(joined, "main") {
			t.Errorf("argv %v carries the configured branch name; only a resolved sha may reach git", argv)
		}
	}
}

// TestDeployRunLandsACommitReachableOnlyByItsSHA covers the fallback for a
// commit that no branch or tag advertises: the plain fetch cannot bring it in,
// so the runner asks the remote for the commit itself and confirms FETCH_HEAD
// is that commit before anything is reset.
func TestDeployRunLandsACommitReachableOnlyByItsSHA(t *testing.T) {
	fx := newFixture(t)
	runGit(t, fx.work, "checkout", "--detach", fx.second)
	if err := os.WriteFile(filepath.Join(fx.work, "app.txt"), []byte("release 4\n"), 0o600); err != nil {
		t.Fatalf("write app.txt: %v", err)
	}
	runGit(t, fx.work, "commit", "-am", "release 4")
	onlyBySHA := runGit(t, fx.work, "rev-parse", "HEAD")
	// Pushed under a ref that is neither a branch nor a tag, so `git fetch
	// --prune origin` does not fetch it.
	runGit(t, fx.work, "push", "origin", "HEAD:refs/keep/only-by-sha")
	// Let the remote serve a want for a commit its advertisement does not name.
	runGit(t, fx.remote, "config", "uploadpack.allowReachableSHA1InWant", "true")

	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: onlyBySHA, RequestID: "sha-only",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run(commit reachable only by sha): %v", err)
	}
	if !result.Succeeded() {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.ToSHA != onlyBySHA {
		t.Errorf("to_sha = %q, want %q", result.ToSHA, onlyBySHA)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != onlyBySHA {
		t.Errorf("checkout HEAD = %s, want %s", got, onlyBySHA)
	}
	sawFetchBySHA := false
	for _, argv := range rec.argvFor("git") {
		if slices.Equal(argv, []string{"git", "fetch", "--prune", "origin", onlyBySHA}) {
			sawFetchBySHA = true
		}
	}
	if !sawFetchBySHA {
		t.Errorf("no fetch asked the remote for the commit %s; argv = %v", onlyBySHA, rec.allArgv())
	}
	if !strings.Contains(lines.joined(), "+ git fetch --prune origin "+onlyBySHA) {
		t.Errorf("relayed output does not echo the fetch by sha:\n%s", lines.joined())
	}
}

// seamReply is what a scripted process boundary answers one command with: what
// the command printed on each stream and how it ended.
type seamReply struct {
	stdout string
	stderr string
	err    error
}

// seamCall is one command a scripted process boundary was handed.
type seamCall struct {
	argv []string
	dir  string
	env  []string
}

// scriptedSeam is a process boundary answered entirely from a table keyed on the
// command's argv, so a whole deploy run can be driven with no git binary and no
// repository on disk. Each key holds the answers its command gives in the order
// it is asked, which is how one argv — `git rev-parse HEAD^{commit}`, read
// before and after the reset — answers differently at the two points of a run. A
// command the table does not cover fails the test: a run must not reach for
// anything the script did not script.
type scriptedSeam struct {
	t       *testing.T
	replies map[string][]seamReply
	calls   []seamCall
}

// exec answers one command from the script, recording it in order with its
// working directory and the extra environment it was handed.
func (s *scriptedSeam) exec(
	ctx context.Context,
	dir string,
	extraEnv []string,
	argv []string,
	emit emitter,
) (string, string, error) {
	s.calls = append(s.calls, seamCall{
		argv: append([]string(nil), argv...),
		dir:  dir,
		env:  append([]string(nil), extraEnv...),
	})
	key := strings.Join(argv, " ")
	queue := s.replies[key]
	if len(queue) == 0 {
		s.t.Errorf("the run issued %q, which the script does not answer", key)
		return "", "", fmt.Errorf("unscripted command %q", key)
	}
	reply := queue[0]
	s.replies[key] = queue[1:]
	if emit != nil {
		if reply.stdout != "" {
			_ = emit("stdout", strings.TrimRight(reply.stdout, "\n"))
		}
		if reply.stderr != "" {
			_ = emit("stderr", strings.TrimRight(reply.stderr, "\n"))
		}
	}
	return reply.stdout, reply.stderr, reply.err
}

// argvs returns every command the boundary was handed, in the order it saw them.
func (s *scriptedSeam) argvs() [][]string {
	out := make([][]string, 0, len(s.calls))
	for _, call := range s.calls {
		out = append(out, call.argv)
	}
	return out
}

// assertDrained fails when the run left a scripted answer unused, which means it
// never issued a command the script expected it to.
func (s *scriptedSeam) assertDrained(t *testing.T) {
	t.Helper()
	for key, queue := range s.replies {
		if len(queue) != 0 {
			t.Errorf("%d scripted answers for %q went unused", len(queue), key)
		}
	}
}

// TestDeployRunIsDrivenEntirelyThroughTheExecSeam proves the process boundary
// covers a whole run: with a boundary that answers from a table, a branch-head
// deploy resolves its commits, fetches, resets and restarts with no git binary,
// no remote and no repository on disk — the configured checkout is an empty
// directory, which is all plan 0.7.2's existence check asks of it. The two git
// look-ups whose output the run parses — rev-parse and ls-remote — reach the
// boundary like the streaming commands do, which is what lets a test double
// intercept an entire deployment.
func TestDeployRunIsDrivenEntirelyThroughTheExecSeam(t *testing.T) {
	const (
		first  = "1111111111111111111111111111111111111111"
		second = "2222222222222222222222222222222222222222"
		tagObj = "3333333333333333333333333333333333333333"
	)
	checkout := filepath.Join(t.TempDir(), "checkout")
	if err := os.MkdirAll(checkout, 0o755); err != nil {
		t.Fatalf("mkdir checkout: %v", err)
	}
	target := config.DeploymentTarget{
		ID: "1", RepoPath: checkout, Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo",
		ComposeFile: filepath.Join(checkout, "docker-compose.yml"),
	}
	headKey := "git rev-parse --verify --end-of-options HEAD^{commit}"
	lsRemoteKey := "git ls-remote --heads --tags origin"
	seam := &scriptedSeam{t: t, replies: map[string][]seamReply{
		// The configured branch's head is asked for twice: before the run the
		// checkout is on the first commit, after the reset it is on the second.
		headKey: {{stdout: first + "\n"}, {stdout: second + "\n"}},
		// The remote advertises main at the second commit, plus an annotated
		// tag, whose peeled line the advertisement reader folds in.
		lsRemoteKey: {{stdout: second + "\trefs/heads/main\n" +
			tagObj + "\trefs/tags/v1.0.0\n" + first + "\trefs/tags/v1.0.0^{}\n"}},
		// The commands that print nothing and succeed answer with the empty
		// reply.
		"git fetch --prune origin " + second:                                {{}},
		"git rev-parse --verify --end-of-options FETCH_HEAD^{commit}":       {{stdout: second + "\n"}},
		"git reset --hard " + second:                                        {{}},
		"docker compose -f " + target.ComposeFile + " up -d --no-deps demo": {{}},
	}}
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = seam.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "seam-only",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if result.Status != "succeeded" || result.Error != "" {
		t.Fatalf("result = %+v, want succeeded", result)
	}
	if result.FromSHA != first || result.ToSHA != second {
		t.Errorf("shas = %s -> %s, want %s -> %s", result.FromSHA, result.ToSHA, first, second)
	}

	wantArgv := [][]string{
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"git", "ls-remote", "--heads", "--tags", "origin"},
		{"git", "fetch", "--prune", "origin", second},
		{"git", "rev-parse", "--verify", "--end-of-options", "FETCH_HEAD^{commit}"},
		{"git", "reset", "--hard", second},
		{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"},
		{"docker", "compose", "-f", target.ComposeFile, "up", "-d", "--no-deps", "demo"},
	}
	got := seam.argvs()
	if len(got) != len(wantArgv) {
		t.Fatalf("the seam was asked for %d commands, want %d: %v", len(got), len(wantArgv), got)
	}
	for i := range wantArgv {
		if !slices.Equal(got[i], wantArgv[i]) {
			t.Errorf("command %d argv = %v, want %v", i, got[i], wantArgv[i])
		}
	}
	seam.assertDrained(t)

	// The run still reports what it did: the echoes reach the operator even
	// though every command was answered from the script.
	text := lines.joined()
	for _, want := range []string{
		"+ git ls-remote --heads --tags origin",
		"+ git fetch --prune origin " + second,
		"+ git reset --hard " + second,
		"+ docker compose",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("relayed output does not contain %q:\n%s", want, text)
		}
	}

	// Every command ran in the configured repo_path, and every git command that
	// reaches the repository carried git's no-prompt switch.
	g := []string{"GIT_TERMINAL_PROMPT=0"}
	wantEnv := [][]string{g, g, g, g, nil, g, nil}
	for i, call := range seam.calls {
		if call.dir != target.RepoPath {
			t.Errorf("command %d ran in %q, want the configured repo_path %q", i, call.dir, target.RepoPath)
		}
		if !slices.Equal(call.env, wantEnv[i]) {
			t.Errorf("command %d env = %v, want %v", i, call.env, wantEnv[i])
		}
	}

	// Nothing was written: the seam answered every command the run issued, so
	// the checkout the run was pointed at is still an empty directory with no
	// repository in it — no git binary was needed and nothing created a `.git`.
	entries, err := os.ReadDir(checkout)
	if err != nil {
		t.Fatalf("read the checkout directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("the checkout holds %v, want nothing written by a run the seam answered", entries)
	}
}

// TestDeployRunSurfacesAFailedLookUpFromTheSeam checks that a look-up's captured
// error stream travels through the boundary into the deployment's failure text:
// an ls-remote that fails with git's fatal message, remote URL and all, produces
// a failed result whose error carries that detail with the URL's credential
// redacted, and nothing is fetched, reset or restarted.
func TestDeployRunSurfacesAFailedLookUpFromTheSeam(t *testing.T) {
	const (
		first    = "1111111111111111111111111111111111111111"
		secret   = "look-up-secret-token"
		redacted = "https://***@example.invalid/repo.git"
	)
	// The checkout exists as a directory and holds no repository: the run's
	// existence check passes and the scripted boundary is what answers.
	checkout := filepath.Join(t.TempDir(), "checkout")
	if err := os.MkdirAll(checkout, 0o755); err != nil {
		t.Fatalf("mkdir checkout: %v", err)
	}
	target := config.DeploymentTarget{
		ID: "1", RepoPath: checkout, Remote: "https://alice:" + secret + "@example.invalid/repo.git",
		Branch: "main", ServiceKind: "compose", ServiceName: "demo",
		ComposeFile: filepath.Join(checkout, "docker-compose.yml"),
	}
	seam := &scriptedSeam{t: t, replies: map[string][]seamReply{
		"git rev-parse --verify --end-of-options HEAD^{commit}": {{stdout: first + "\n"}},
		"git ls-remote --heads --tags " + target.Remote: {{
			stderr: "fatal: unable to access '" + target.Remote + "/': Could not resolve host: example.invalid\n",
			err:    errors.New("exit status 128"),
		}},
	}}
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = seam.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "seam-lookup-fails",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for an unreachable remote: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("result = %+v, want failed", result)
	}
	if result.FromSHA != first {
		t.Errorf("from_sha = %q, want %q", result.FromSHA, first)
	}
	if result.ToSHA != "" {
		t.Errorf("to_sha = %q, want empty for a run that landed nothing", result.ToSHA)
	}
	// The detail git printed on its error stream is what the failure names.
	for _, want := range []string{"ls-remote", redacted, "Could not resolve host"} {
		if !strings.Contains(result.Error, want) {
			t.Errorf("error = %q, want it to contain %q", result.Error, want)
		}
	}
	for _, leak := range []string{secret, "alice:"} {
		if strings.Contains(result.Error, leak) {
			t.Errorf("error text leaks %q: %q", leak, result.Error)
		}
		if strings.Contains(lines.joined(), leak) {
			t.Errorf("relayed output leaks %q:\n%s", leak, lines.joined())
		}
	}
	// The run stopped at the failed look-up: nothing was fetched, reset or
	// restarted.
	if got := seam.argvs(); len(got) != 2 {
		t.Errorf("the seam was asked for %d commands, want the HEAD look-up and the failed ls-remote: %v",
			len(got), got)
	}
	seam.assertDrained(t)
}

// TestDeployErrorsWrapTheirCauseAndKeepTheirMessage proves the six failures of
// the fetch-and-resolve path are wrap sites (plan 0.14.1): the cause each one
// reports stays reachable through errors.Is and errors.Unwrap, and the rendered
// message is byte-identical to the one the %v spelling produced, so no relayed
// line and no recorded failure text changes for an operator. Every case answers
// the process boundary from a scripted table, with no git binary and no
// repository on disk.
func TestDeployErrorsWrapTheirCauseAndKeepTheirMessage(t *testing.T) {
	const (
		// commit is a 40-hex revision the local object store does not have, and
		// main is the commit the remote advertises its branch at.
		commit = "1111111111111111111111111111111111111111"
		main   = "2222222222222222222222222222222222222222"
		// malformed is a line `git ls-remote` never prints: its first field is
		// not a commit sha, so the advertisement reader refuses it.
		malformed = "not-a-sha\trefs/heads/main"
	)
	// sentinel is the cause a failing command hands back across the process
	// boundary: an exit status carries no identity of its own, so a caller could
	// only ever have matched it through the wrap.
	sentinel := errors.New("exit status 128")
	revParse := func(rev string) string {
		return "git rev-parse --verify --end-of-options " + rev
	}
	lsRemote := "git ls-remote --heads --tags origin"
	advertisesMain := seamReply{stdout: main + "\trefs/heads/main\n"}
	lostObject := seamReply{stderr: "fatal: bad object\n", err: sentinel}

	checkout := filepath.Join(t.TempDir(), "no-such-checkout")
	// A target with an absolute repo_path, a remote that needs no redaction and
	// a service kind the run accepts: each case fails inside the fetch and
	// resolve path, not in validation.
	target := config.DeploymentTarget{
		ID: "1", RepoPath: checkout, Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo",
		ComposeFile: filepath.Join(checkout, "docker-compose.yml"),
	}

	cases := []struct {
		name string
		// replies is the script this case's boundary answers from; every entry
		// is consumed once, which assertDrained checks.
		replies map[string][]seamReply
		// resolve issues the commands this case exercises and returns the error
		// under test.
		resolve func(d *Deployer) error
		// wantCause is the cause to reach with errors.Is, for the cases whose
		// cause the test holds an identity for.
		wantCause error
		// wantCauseMsg is the exact text of the cause errors.Unwrap returns.
		wantCauseMsg string
		// wantMessage is the exact text of the returned error.
		wantMessage string
	}{
		{
			// deploy.go:512 — a sha revision the local look-up cannot answer and
			// a plain fetch that fails.
			name: "git-fetch-of-the-remote-fails",
			replies: map[string][]seamReply{
				revParse(commit + "^{commit}"): {lostObject},
				"git fetch --prune origin": {
					{stderr: "fatal: unable to access 'origin': refused\n", err: sentinel},
				},
			},
			resolve: func(d *Deployer) error {
				_, err := d.fetchAndResolve(context.Background(), target, commit, nil)
				return err
			},
			wantCause:    sentinel,
			wantCauseMsg: sentinel.Error(),
			wantMessage:  "git fetch origin failed: " + sentinel.Error(),
		},
		{
			// deploy.go:520 — the plain fetch succeeded, the commit is still not
			// reachable from any advertised ref, and asking for the commit
			// itself fails.
			name: "commit-is-not-on-the-remote",
			replies: map[string][]seamReply{
				revParse(commit + "^{commit}"): {lostObject, lostObject},
				"git fetch --prune origin":     {{}},
				"git fetch --prune origin " + commit: {
					{stderr: "fatal: remote error: upload-pack: not our ref\n", err: sentinel},
				},
			},
			resolve: func(d *Deployer) error {
				_, err := d.fetchAndResolve(context.Background(), target, commit, nil)
				return err
			},
			wantCause:    sentinel,
			wantCauseMsg: sentinel.Error(),
			wantMessage:  "commit " + commit + " is not on the remote: " + sentinel.Error(),
		},
		{
			// deploy.go:579 — the remote advertised the branch, and fetching the
			// advertised sha by value fails.
			name: "git-fetch-of-the-advertised-sha-fails",
			replies: map[string][]seamReply{
				lsRemote:                           {advertisesMain},
				"git fetch --prune origin " + main: {{stderr: "fatal: early EOF\n", err: sentinel}},
			},
			resolve: func(d *Deployer) error {
				_, err := d.fetchRef(context.Background(), target, "main", nil)
				return err
			},
			wantCause:    sentinel,
			wantCauseMsg: sentinel.Error(),
			wantMessage:  "git fetch origin " + main + " failed: " + sentinel.Error(),
		},
		{
			// deploy.go:583 — the fetch landed, and FETCH_HEAD names no commit.
			// The look-up rebuilds its cause from git's own message, so the
			// failure text is git's and not the exit status.
			name: "the-fetched-ref-does-not-name-a-commit",
			replies: map[string][]seamReply{
				lsRemote:                           {advertisesMain},
				"git fetch --prune origin " + main: {{}},
				revParse("FETCH_HEAD^{commit}"):    {lostObject},
			},
			resolve: func(d *Deployer) error {
				_, err := d.fetchRef(context.Background(), target, "main", nil)
				return err
			},
			wantCauseMsg: "fatal: bad object",
			wantMessage:  "the fetched ref main does not name a commit: fatal: bad object",
		},
		{
			// deploy.go:607 — the ref advertisement could not be listed.
			name: "git-ls-remote-fails",
			replies: map[string][]seamReply{
				lsRemote: {{stderr: "fatal: unable to access\n", err: sentinel}},
			},
			resolve: func(d *Deployer) error {
				_, err := d.resolveRef(context.Background(), target, "main", nil)
				return err
			},
			wantCauseMsg: "fatal: unable to access",
			wantMessage:  "git ls-remote origin failed: fatal: unable to access",
		},
		{
			// deploy.go:611 — the advertisement came back and could not be read.
			name: "the-ref-advertisement-cannot-be-read",
			replies: map[string][]seamReply{
				lsRemote: {{stdout: malformed + "\n"}},
			},
			resolve: func(d *Deployer) error {
				_, err := d.resolveRef(context.Background(), target, "main", nil)
				return err
			},
			wantCauseMsg: fmt.Sprintf("unexpected ls-remote line %q", malformed),
			wantMessage: "the ref advertisement from origin could not be read: " +
				fmt.Sprintf("unexpected ls-remote line %q", malformed),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seam := &scriptedSeam{t: t, replies: tc.replies}
			d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
			d.exec = seam.exec

			err := tc.resolve(d)
			if err == nil {
				t.Fatal("the resolver returned no error")
			}
			// The cause is reachable through the returned error: errors.Unwrap
			// always yields it, and errors.Is matches it wherever the test holds
			// the identity of the error that crossed the boundary.
			cause := errors.Unwrap(err)
			if cause == nil {
				t.Fatalf("errors.Unwrap(%q) = nil, want the wrapped cause", err.Error())
			}
			if tc.wantCause != nil && !errors.Is(err, tc.wantCause) {
				t.Errorf("errors.Is(err, %v) = false, want true: err = %q", tc.wantCause, err.Error())
			}
			if got := cause.Error(); got != tc.wantCauseMsg {
				t.Errorf("the wrapped cause = %q, want %q", got, tc.wantCauseMsg)
			}
			// Wrapping the cause changed no text: the failure an operator reads
			// is the one the %v spelling produced.
			if got := err.Error(); got != tc.wantMessage {
				t.Errorf("error = %q, want %q", got, tc.wantMessage)
			}
			seam.assertDrained(t)
		})
	}
}

// TestDeployValidateTargetForRunRefusesATargetThatCannotBeRun checks the
// per-run guard over the configured fields: a target that arrived through a
// pushed configuration is re-validated before any command runs, and every field
// that becomes an argv word is refused when it would be an option or carry
// whitespace.
func TestDeployValidateTargetForRunRefusesATargetThatCannotBeRun(t *testing.T) {
	good := config.DeploymentTarget{
		ID: "1", RepoPath: "/srv/app", Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo", ComposeFile: "/srv/app/docker-compose.yml",
	}
	if err := validateTargetForRun(good); err != nil {
		t.Fatalf("validateTargetForRun(valid target) = %v, want nil", err)
	}
	cases := []struct {
		name   string
		mutate func(*config.DeploymentTarget)
	}{
		{"missing-id", func(target *config.DeploymentTarget) { target.ID = "  " }},
		{"relative-repo-path", func(target *config.DeploymentTarget) { target.RepoPath = "srv/app" }},
		{"empty-repo-path", func(target *config.DeploymentTarget) { target.RepoPath = "" }},
		{"empty-remote", func(target *config.DeploymentTarget) { target.Remote = "" }},
		{"option-remote", func(target *config.DeploymentTarget) { target.Remote = "--upload-pack=evil" }},
		{"whitespace-remote", func(target *config.DeploymentTarget) { target.Remote = "origin main" }},
		{"empty-branch", func(target *config.DeploymentTarget) { target.Branch = "  " }},
		{"bad-branch", func(target *config.DeploymentTarget) { target.Branch = "a..b" }},
		{"unknown-service-kind", func(target *config.DeploymentTarget) { target.ServiceKind = "k8s" }},
	}
	for _, tc := range cases {
		target := good
		tc.mutate(&target)
		if err := validateTargetForRun(target); err == nil {
			t.Errorf("validateTargetForRun(%s) accepted the target", tc.name)
		}
	}
}

// TestDeployRunRefusesARepoTargetThatCannotBeUsed checks the run-level answer
// for a target the host cannot use: a relative repository path reaches
// validateTargetForRun and ends as a failed result with no command run, while a
// checkout that does not exist on this host is refused with
// repo_path_unavailable before any command — plan 0.7.2 requires repo_path to
// exist on the host, so the run never hands git a directory that is not there,
// which is what the failed "no readable HEAD" result used to report after the
// fact.
func TestDeployRunRefusesARepoTargetThatCannotBeUsed(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	d := NewDeployer(nil, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	relative := fx.composeTarget()
	relative.RepoPath = "srv/app"
	result, err := d.Run(context.Background(), relative, DeployRequest{
		TargetID: "1", RequestID: "relative-path",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run(relative repo_path) returned a protocol error: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("status = %q, want failed", result.Status)
	}
	if !strings.Contains(result.Error, "repo_path") {
		t.Errorf("error = %q, want it to name the relative repo_path", result.Error)
	}
	assertZeroCalls(t, rec)

	missing := fx.composeTarget()
	missing.RepoPath = filepath.Join(t.TempDir(), "no-such-checkout")
	result, err = d.Run(context.Background(), missing, DeployRequest{
		TargetID: "1", RequestID: "missing-path",
	}, (&sink{}).emit)
	code, ok := DeployCode(err)
	if !ok || code != CodeRepoPathUnavailable {
		t.Fatalf("Run(checkout that does not exist) = %+v, %v, want a %s refusal",
			result, err, CodeRepoPathUnavailable)
	}
	if !strings.Contains(err.Error(), CodeRepoPathUnavailable) {
		t.Errorf("error text = %q, want it to name %q", err.Error(), CodeRepoPathUnavailable)
	}
	if !strings.Contains(err.Error(), missing.RepoPath) {
		t.Errorf("error text = %q, want it to name the configured repo_path %q", err.Error(), missing.RepoPath)
	}
	if result != (DeployResult{}) {
		t.Errorf("result = %+v, want no result for a refused run", result)
	}
	// The refusal comes before any command: nothing is looked up, fetched, reset
	// or restarted against a path that is not there.
	assertZeroCalls(t, rec)
}

// TestRepoPathUnavailableChecksTheHostFilesystem checks the stat the deploy
// runner applies to a configured checkout (plan 0.7.2): an existing directory is
// usable, including one a symlink reaches, a path that is missing or that names
// something other than a directory is not, and a relative or empty path is never
// stat'ed at all — it would resolve against the agent's own working directory,
// and validateTargetForRun refuses it on shape.
func TestRepoPathUnavailableChecksTheHostFilesystem(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "checkout")
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatalf("mkdir checkout: %v", err)
	}
	file := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(file, []byte("not a checkout\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", file, err)
	}
	link := filepath.Join(root, "checkout-link")
	if err := os.Symlink(directory, link); err != nil {
		t.Fatalf("symlink %s: %v", link, err)
	}
	dangling := filepath.Join(root, "dangling-link")
	if err := os.Symlink(filepath.Join(root, "gone"), dangling); err != nil {
		t.Fatalf("symlink %s: %v", dangling, err)
	}

	cases := []struct {
		name     string
		repoPath string
		wantErr  bool
	}{
		{name: "existing-directory", repoPath: directory},
		{name: "symlink-to-directory", repoPath: link},
		{name: "missing-directory", repoPath: filepath.Join(root, "no-such-checkout"), wantErr: true},
		{name: "dangling-symlink", repoPath: dangling, wantErr: true},
		{name: "regular-file", repoPath: file, wantErr: true},
		{name: "directory-named-through-a-file", repoPath: filepath.Join(file, "checkout"), wantErr: true},
		// Nothing relatives: the run's shape validation refuses these later, as
		// a failed result rather than a host-filesystem refusal.
		{name: "relative-path", repoPath: "srv/app"},
		{name: "relative-path-that-exists", repoPath: "."},
		{name: "empty-path", repoPath: ""},
	}
	for _, tc := range cases {
		err := repoPathUnavailable(tc.repoPath)
		if tc.wantErr && err == nil {
			t.Errorf("repoPathUnavailable(%q) = nil, want a refusal", tc.repoPath)
			continue
		}
		if !tc.wantErr && err != nil {
			t.Errorf("repoPathUnavailable(%q) = %v, want nil", tc.repoPath, err)
			continue
		}
		if err != nil && !strings.Contains(err.Error(), tc.repoPath) {
			t.Errorf("repoPathUnavailable(%q) error = %q, want it to name the path", tc.repoPath, err.Error())
		}
	}
}

// TestDeployRefusesARepoPathThatIsNotADirectoryOnTheHost pins the host-side
// existence half of plan 0.7.2 across both entry points: a configured checkout
// that is missing, or that exists as a file rather than a directory, is refused
// with repo_path_unavailable on Run and on Rollback alike, before any command
// runs, and the refusal names both the code and the path.
func TestDeployRefusesARepoPathThatIsNotADirectoryOnTheHost(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(file, []byte("not a checkout\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", file, err)
	}
	cases := []struct {
		name     string
		repoPath string
	}{
		{name: "missing-directory", repoPath: filepath.Join(root, "no-such-checkout")},
		{name: "regular-file", repoPath: file},
	}
	for _, tc := range cases {
		for _, kind := range []string{"deploy", "rollback"} {
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				target := config.DeploymentTarget{
					ID: "1", RepoPath: tc.repoPath, Remote: "origin", Branch: "main",
					ServiceKind: "compose", ServiceName: "demo",
					ComposeFile: filepath.Join(tc.repoPath, "docker-compose.yml"),
				}
				rec := newRecorder()
				d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
				d.exec = rec.exec

				req := DeployRequest{TargetID: "1", RequestID: "refused-" + tc.name}
				var (
					result DeployResult
					err    error
				)
				if kind == "deploy" {
					result, err = d.Run(context.Background(), target, req, (&sink{}).emit)
				} else {
					result, err = d.Rollback(context.Background(), target, strings.Repeat("a", 40), req, (&sink{}).emit)
				}
				code, ok := DeployCode(err)
				if !ok || code != CodeRepoPathUnavailable {
					t.Fatalf("%s code = %q (%v) with result %+v, want %q", kind, code, ok, result, CodeRepoPathUnavailable)
				}
				// The rendered error is what the router logs beside the stream
				// id, naming the code and the path an administrator has to fix;
				// the wire carries the code alone.
				for _, want := range []string{CodeRepoPathUnavailable, tc.repoPath} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("%s error text = %q, want it to name %q", kind, err.Error(), want)
					}
				}
				if result != (DeployResult{}) {
					t.Errorf("%s result = %+v, want none for a refused run", kind, result)
				}
				assertZeroCalls(t, rec)
			})
		}
	}
}

// TestDeployReachesGitForAnExistingDirectoryThatIsNotARepository checks the
// other side of the existence check: it asks only whether the configured path is
// a directory on this host, so an existing directory that is not a git checkout
// is not refused there. The run proceeds to its HEAD look-up and fails there, as
// a failed deployment result — which is what the acceptance negative case needs
// of a target that points at a directory such as /etc.
func TestDeployReachesGitForAnExistingDirectoryThatIsNotARepository(t *testing.T) {
	checkout := t.TempDir()
	target := config.DeploymentTarget{
		ID: "1", RepoPath: checkout, Remote: "origin", Branch: "main",
		ServiceKind: "compose", ServiceName: "demo",
		ComposeFile: filepath.Join(checkout, "docker-compose.yml"),
	}
	rec := newRecorder()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "not-a-repository",
	}, (&sink{}).emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for a directory that is not a repository: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("result = %+v, want failed", result)
	}
	if !strings.Contains(result.Error, "no readable HEAD") {
		t.Errorf("error = %q, want it to name the unreadable HEAD", result.Error)
	}
	// The HEAD look-up is the first thing the run asks of the directory, so the
	// run reached the process boundary instead of refusing the path.
	argvs := rec.allArgv()
	if len(argvs) == 0 || !slices.Equal(argvs[0], []string{"git", "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"}) {
		t.Errorf("commands run in the directory = %v, want the HEAD look-up first", argvs)
	}
}

// TestDeployRepoPathRefusalLeavesAnExistingCheckoutUntouched proves the refusal
// costs nothing on the host: the checkout the run points at sits where the
// operator left it, at the commit the run would have moved it off, and no
// command reached the process boundary.
func TestDeployRepoPathRefusalLeavesAnExistingCheckoutUntouched(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	// The path names a directory that is not there; the fixture's checkout sits
	// elsewhere on the same host at commit 1 while the remote's main is at
	// commit 2, so a run that proceeded would move HEAD.
	target.RepoPath = filepath.Join(t.TempDir(), "checkout")

	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", RequestID: "missing-checkout",
	}, (&sink{}).emit)
	if code, ok := DeployCode(err); !ok || code != CodeRepoPathUnavailable {
		t.Fatalf("code = %q (%v) with result %+v, want %q", code, ok, result, CodeRepoPathUnavailable)
	}
	assertZeroCalls(t, rec)
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want it left at %s", got, fx.first)
	}
}

// TestDeployErrorRendersItsCodeAndUnwrapsItsCause checks the error type the
// router answers with: the code is the stable wire value, the message names the
// refusal, a wrapped cause stays reachable through errors.Is, and an error that
// carries no code falls through to the caller's default.
func TestDeployErrorRendersItsCodeAndUnwrapsItsCause(t *testing.T) {
	var nilErr *DeployError
	if got := nilErr.Error(); got != "" {
		t.Errorf("nil DeployError.Error() = %q, want empty", got)
	}
	if nilErr.Unwrap() != nil {
		t.Error("nil DeployError.Unwrap() is non-nil")
	}
	if code, ok := DeployCode(nil); ok || code != "" {
		t.Errorf("DeployCode(nil) = %q (%v), want no code", code, ok)
	}

	cause := errors.New("exit status 1")
	wrapped := &DeployError{Code: CodeDeployFailed, Message: "the restart failed", Err: cause}
	for _, want := range []string{CodeDeployFailed, "the restart failed", "exit status 1"} {
		if !strings.Contains(wrapped.Error(), want) {
			t.Errorf("DeployError.Error() = %q, want it to contain %q", wrapped.Error(), want)
		}
	}
	if !errors.Is(wrapped, cause) {
		t.Error("errors.Is does not reach the wrapped cause")
	}
	if code, ok := DeployCode(wrapped); !ok || code != CodeDeployFailed {
		t.Errorf("DeployCode = %q (%v), want %q", code, ok, CodeDeployFailed)
	}

	plain := &DeployError{Code: CodeSystemdUnavailable, Message: "no systemctl on this host"}
	for _, want := range []string{CodeSystemdUnavailable, "no systemctl on this host"} {
		if !strings.Contains(plain.Error(), want) {
			t.Errorf("DeployError.Error() = %q, want it to contain %q", plain.Error(), want)
		}
	}
	if plain.Unwrap() != nil {
		t.Error("a DeployError with no cause unwraps to non-nil")
	}

	if code, ok := DeployCode(errors.New("not a deploy error")); ok || code != "" {
		t.Errorf("DeployCode(plain error) = %q (%v), want no code", code, ok)
	}
	if _, ok := DeployCode(&DeployError{Message: "no code"}); ok {
		t.Error("a DeployError with an empty code reported one")
	}
}

// TestDeployerRemembersTheLastRunsForIdempotency checks the bounded idempotency
// table: a request id is answered from it until maxRememberedRuns newer runs
// have pushed it out, and re-remembering an id already in the table replaces
// its result without adding a second order entry.
func TestDeployerRemembersTheLastRunsForIdempotency(t *testing.T) {
	d := NewDeployer(nil, quietLogger(), nil)
	for i := 0; i < maxRememberedRuns; i++ {
		d.remember(fmt.Sprintf("req-%03d", i), DeployResult{
			Status: "succeeded", ToSHA: strings.Repeat("a", 40),
		})
	}
	if got := len(d.results); got != maxRememberedRuns {
		t.Fatalf("remembered %d results, want %d", got, maxRememberedRuns)
	}
	if got := len(d.resultOrder); got != maxRememberedRuns {
		t.Fatalf("order holds %d ids, want %d", got, maxRememberedRuns)
	}

	d.remember("req-000", DeployResult{Status: "failed"})
	if got := len(d.resultOrder); got != maxRememberedRuns {
		t.Errorf("re-remembering an id grew the order to %d, want %d", got, maxRememberedRuns)
	}
	if got := d.results["req-000"]; got.Status != "failed" {
		t.Errorf("req-000 = %+v, want the replaced result", got)
	}

	d.remember("req-new", DeployResult{Status: "succeeded"})
	if _, ok := d.results["req-000"]; ok {
		t.Error("the oldest entry was not evicted")
	}
	if _, ok := d.results["req-new"]; !ok {
		t.Error("the newest entry is missing")
	}
	if got := len(d.results); got != maxRememberedRuns {
		t.Errorf("remembered %d results after eviction, want %d", got, maxRememberedRuns)
	}
	if got := len(d.resultOrder); got != maxRememberedRuns {
		t.Errorf("order holds %d ids after eviction, want %d", got, maxRememberedRuns)
	}
}

// TestParseRefAdvertisementAndMatchRemoteRef checks the advertisement reader and
// the name matcher against the shape `git ls-remote --heads --tags` prints: a
// branch and a lightweight tag name their commit directly, an annotated tag adds
// a `^{}` line whose sha is the commit its tag object peels to, and matching
// follows git's expansion order with a tag winning over a same-named branch.
func TestParseRefAdvertisementAndMatchRemoteRef(t *testing.T) {
	const (
		commitA = "1111111111111111111111111111111111111111"
		commitB = "2222222222222222222222222222222222222222"
		commitC = "3333333333333333333333333333333333333333"
		tagObjD = "4444444444444444444444444444444444444444"
		tagObjE = "5555555555555555555555555555555555555555"
	)
	advertisement := strings.Join([]string{
		commitA + "\trefs/heads/feature/deploy-ref",
		commitB + "\trefs/heads/main",
		commitC + "\trefs/tags/light",
		tagObjD + "\trefs/tags/release",
		commitB + "\trefs/tags/release^{}",
		tagObjE + "\trefs/tags/dual",
		commitB + "\trefs/tags/dual^{}",
		commitC + "\trefs/heads/dual",
	}, "\n") + "\n"

	refs, err := parseRefAdvertisement(advertisement)
	if err != nil {
		t.Fatalf("parseRefAdvertisement: %v", err)
	}
	if len(refs) != 6 {
		t.Fatalf("parsed %d refs, want 6 (the two `^{}` lines fold into their tags): %+v", len(refs), refs)
	}
	for _, ref := range refs {
		if strings.HasSuffix(ref.name, "^{}") {
			t.Errorf("a peeled line was kept as a ref of its own: %+v", ref)
		}
	}

	cases := []struct {
		ask        string
		wantFound  bool
		wantName   string
		wantSHA    string
		wantCommit string
	}{
		{ask: "main", wantFound: true, wantName: "refs/heads/main", wantSHA: commitB, wantCommit: commitB},
		{ask: "feature/deploy-ref", wantFound: true, wantName: "refs/heads/feature/deploy-ref", wantSHA: commitA, wantCommit: commitA},
		{ask: "light", wantFound: true, wantName: "refs/tags/light", wantSHA: commitC, wantCommit: commitC},
		{ask: "release", wantFound: true, wantName: "refs/tags/release", wantSHA: tagObjD, wantCommit: commitB},
		{ask: "refs/tags/release", wantFound: true, wantName: "refs/tags/release", wantSHA: tagObjD, wantCommit: commitB},
		{ask: "refs/heads/main", wantFound: true, wantName: "refs/heads/main", wantSHA: commitB, wantCommit: commitB},
		{ask: "heads/main", wantFound: true, wantName: "refs/heads/main", wantSHA: commitB, wantCommit: commitB},
		{ask: "dual", wantFound: true, wantName: "refs/tags/dual", wantSHA: tagObjE, wantCommit: commitB},
		{ask: "refs/heads/dual", wantFound: true, wantName: "refs/heads/dual", wantSHA: commitC, wantCommit: commitC},
		{ask: "does-not-exist"},
		{ask: "refs/heads/does-not-exist"},
		{ask: "release^{}"},
	}
	for _, tc := range cases {
		ref, ok := matchRemoteRef(refs, tc.ask)
		if ok != tc.wantFound {
			t.Errorf("matchRemoteRef(%q) found = %v, want %v", tc.ask, ok, tc.wantFound)
			continue
		}
		if !ok {
			continue
		}
		if ref.name != tc.wantName || ref.sha != tc.wantSHA {
			t.Errorf("matchRemoteRef(%q) = %+v, want %s at %s", tc.ask, ref, tc.wantName, tc.wantSHA)
		}
		if got := ref.commit(); got != tc.wantCommit {
			t.Errorf("matchRemoteRef(%q).commit() = %q, want %q", tc.ask, got, tc.wantCommit)
		}
	}

	// Empty output is an empty advertisement, and a line that is not a sha and a
	// refname is refused rather than silently skipped.
	empty, err := parseRefAdvertisement("")
	if err != nil || len(empty) != 0 {
		t.Errorf("parseRefAdvertisement(\"\") = %v, %v, want no refs and no error", empty, err)
	}
	for _, bad := range []string{"nonsense\n", "deadbeef\trefs/heads/main\n", commitA + " refs/heads/main\n"} {
		if got, err := parseRefAdvertisement(bad); err == nil {
			t.Errorf("parseRefAdvertisement(%q) = %+v, want an error", bad, got)
		}
	}
}

// TestRemoteRedactionHelpers checks the remote redaction: a URL's userinfo is
// the part that can carry a credential, so it is the part that is masked,
// wherever it appears — in a rendered remote, in a line of command output, or
// in an error message that quoted the value.
func TestRemoteRedactionHelpers(t *testing.T) {
	rems := []struct {
		remote       string
		wantUserinfo string
		wantRedacted string
	}{
		{remote: "https://alice:token@example.com/org/repo.git", wantUserinfo: "alice:token@", wantRedacted: "https://***@example.com/org/repo.git"},
		{remote: "https://token@example.com/repo.git", wantUserinfo: "token@", wantRedacted: "https://***@example.com/repo.git"},
		{remote: "ssh://git@example.com/repo.git", wantUserinfo: "git@", wantRedacted: "ssh://***@example.com/repo.git"},
		{remote: "file://alice:secret@/srv/git/demo.git", wantUserinfo: "alice:secret@", wantRedacted: "file://***@/srv/git/demo.git"},
		// A password carrying an unescaped '@' stays whole inside the redacted
		// part, and an empty userinfo is nothing to redact.
		{remote: "https://alice:p@ss@example.com/repo.git", wantUserinfo: "alice:p@ss@", wantRedacted: "https://***@example.com/repo.git"},
		{remote: "https://@example.com/repo.git", wantUserinfo: "", wantRedacted: "https://@example.com/repo.git"},
		{remote: "origin", wantUserinfo: "", wantRedacted: "origin"},
		{remote: "/srv/git/demo.git", wantUserinfo: "", wantRedacted: "/srv/git/demo.git"},
		{remote: "git@example.com:org/repo.git", wantUserinfo: "", wantRedacted: "git@example.com:org/repo.git"},
		{remote: "https://example.com/@scope/repo.git", wantUserinfo: "", wantRedacted: "https://example.com/@scope/repo.git"},
	}
	for _, tc := range rems {
		if got := remoteUserinfo(tc.remote); got != tc.wantUserinfo {
			t.Errorf("remoteUserinfo(%q) = %q, want %q", tc.remote, got, tc.wantUserinfo)
		}
		if got := redactRemote(tc.remote); got != tc.wantRedacted {
			t.Errorf("redactRemote(%q) = %q, want %q", tc.remote, got, tc.wantRedacted)
		}
	}

	const remote = "https://alice:token@example.com/org/repo.git"
	in := []struct {
		text string
		want string
	}{
		{
			text: "fatal: unable to access 'https://alice:token@example.com/org/repo.git/': refused",
			want: "fatal: unable to access 'https://***@example.com/org/repo.git/': refused",
		},
		{
			text: "remote \"https://alice:token@example.com/org/repo.git\" is unusable",
			want: "remote \"https://***@example.com/org/repo.git\" is unusable",
		},
		{text: "nothing to redact here", want: "nothing to redact here"},
	}
	for _, tc := range in {
		if got := redactRemoteIn(tc.text, remote); got != tc.want {
			t.Errorf("redactRemoteIn(%q) = %q, want %q", tc.text, got, tc.want)
		}
	}

	// A control character in the userinfo is escaped when the value is quoted
	// with %q, so the escaped spelling has to be scrubbed as well.
	escaped := "https://alice:sec\nret@example.com/repo.git"
	if got := redactRemoteIn(fmt.Sprintf("%q", escaped), escaped); strings.Contains(got, "sec") || !strings.Contains(got, "https://***@example.com/repo.git") {
		t.Errorf("redactRemoteIn of a quoted remote = %q, want the userinfo scrubbed", got)
	}

	// The validation error for a remote that cannot be an argv word reports it
	// redacted too: a URL with a whitespace-bearing password never echoes it.
	target := config.DeploymentTarget{
		ID: "1", RepoPath: "/srv/app", Remote: escaped, Branch: "main",
		ServiceKind: "systemd", ServiceName: "demo",
	}
	err := validateTargetForRun(target)
	if err == nil {
		t.Fatal("validateTargetForRun accepted a remote containing a control character")
	}
	if strings.Contains(err.Error(), "alice") || strings.Contains(err.Error(), "sec") {
		t.Errorf("validateTargetForRun error leaks the credential: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "https://***@example.com/repo.git") {
		t.Errorf("validateTargetForRun error = %q, want the remote redacted", err.Error())
	}
}

// TestLineWriterTruncatesAndSplitsLines checks the streaming writer: lines are
// split on newlines, a carriage return is dropped, and an over-long line is cut
// at the cap with an ellipsis so it cannot exceed a frame.
func TestLineWriterTruncatesAndSplitsLines(t *testing.T) {
	var mu sync.Mutex
	var got []string
	var streams []string
	lw := &lineWriter{
		mu: &mu,
		emit: func(stream, line string) error {
			got = append(got, line)
			streams = append(streams, stream)
			return nil
		},
		max: 16,
	}
	out := lw.withStream("stdout")
	errStream := lw.withStream("stderr")

	writes := []struct {
		w    *streamWriter
		text string
	}{
		{out, "first line\r\nsecond"},
		{errStream, " error\n"},
		{out, " half\n"}, // completes stdout's partial line, not stderr's
		{out, strings.Repeat("x", 100) + "\n"},
		{errStream, "stderr partial"},
	}
	for _, w := range writes {
		if _, err := w.w.Write([]byte(w.text)); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := lw.flushAll(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	want := []string{
		"first line",
		" error",
		"second half",
		strings.Repeat("x", 16) + "…",
		"stderr partial",
	}
	wantStreams := []string{"stdout", "stderr", "stdout", "stdout", "stderr"}
	if len(got) != len(want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i, got[i], want[i])
		}
		if streams[i] != wantStreams[i] {
			t.Errorf("line %d stream = %q, want %q", i, streams[i], wantStreams[i])
		}
	}
}

// The environment the helper child process reads. It is the child's only
// channel to the test that started it, so no shell and no script file is needed
// to exercise the process boundary.
const (
	deployHelperFlag  = "FLEETVIEW_DEPLOY_TEST_HELPER"
	deployHelperNote  = "FLEETVIEW_DEPLOY_TEST_NOTE"
	deployHelperLines = "FLEETVIEW_DEPLOY_TEST_LINES"
	deployHelperExit  = "FLEETVIEW_DEPLOY_TEST_EXIT"
)

// TestDeployHelperProcess is not a test: it is the child process the
// execCommand tests start so the process boundary runs a real subprocess
// without a shell. Without the marker variable it returns at once.
func TestDeployHelperProcess(t *testing.T) {
	if os.Getenv(deployHelperFlag) != "1" {
		return
	}
	fmt.Fprintln(os.Stdout, "note="+os.Getenv(deployHelperNote))
	fmt.Fprintln(os.Stdout, "has_path="+strconv.FormatBool(os.Getenv("PATH") != ""))
	if count, err := strconv.Atoi(os.Getenv(deployHelperLines)); err == nil && count > 0 {
		for i := 0; i < count; i++ {
			fmt.Fprintf(os.Stdout, "line %05d\n", i)
		}
		fmt.Fprintln(os.Stdout, strings.Repeat("L", 100*1024))
	}
	fmt.Fprintln(os.Stderr, "err")
	code := 3
	if raw := os.Getenv(deployHelperExit); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			code = parsed
		}
	}
	os.Exit(code)
}

// deployHelperArgv is the command the execCommand tests start: this test binary
// running only the helper above, so no external program and no shell is
// involved.
func deployHelperArgv() []string {
	return []string{os.Args[0], "-test.run=^TestDeployHelperProcess$"}
}

// TestDeployExecCommandRunsWithoutAShell checks the production process
// boundary: the argv is executed directly, the extra environment reaches the
// child on top of the inherited environment (PATH among it), both streams are
// relayed under their own names and handed back in full, and a non-zero exit is
// reported as an exit status.
func TestDeployExecCommandRunsWithoutAShell(t *testing.T) {
	var lines []string
	var streams []string
	var mu sync.Mutex
	emit := func(stream, line string) error {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, line)
		streams = append(streams, stream)
		return nil
	}

	env := []string{deployHelperFlag + "=1", deployHelperNote + "=given-by-the-caller"}
	stdout, stderr, err := execCommand(context.Background(), t.TempDir(), env, deployHelperArgv(), emit)
	if err == nil {
		t.Fatal("execCommand succeeded on a failing command")
	} else if !strings.Contains(err.Error(), "exit status 3") {
		t.Errorf("error = %v, want an exit status 3", err)
	}
	joined := strings.Join(lines, "|")
	for _, want := range []string{"note=given-by-the-caller", "has_path=true", "err"} {
		if !strings.Contains(joined, want) {
			t.Errorf("relayed lines = %q, want %q", joined, want)
		}
	}
	seen := map[string]bool{}
	for _, s := range streams {
		seen[s] = true
	}
	if !seen["stdout"] || !seen["stderr"] {
		t.Errorf("streams = %v, want both stdout and stderr named", streams)
	}
	// The capture the look-ups read: what the child printed on each stream
	// reaches the caller whole, beside the truncated relay.
	if !strings.Contains(stdout, "note=given-by-the-caller") {
		t.Errorf("returned stdout = %q, want the child's note line", stdout)
	}
	if !strings.Contains(stderr, "err") {
		t.Errorf("returned stderr = %q, want what the child wrote there", stderr)
	}
}

// TestDeployExecCommandBoundsEveryRelayedLine checks the output bound at the
// process boundary: every line the child writes is relayed — the stream is not
// truncated — and a line longer than the cap is cut with the truncation marker
// so no single line can exceed a channel frame, however much the command wrote
// on it.
func TestDeployExecCommandBoundsEveryRelayedLine(t *testing.T) {
	const lineCount = 5000
	var mu sync.Mutex
	var lines []string
	emit := func(_, line string) error {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, line)
		return nil
	}

	env := []string{
		deployHelperFlag + "=1",
		deployHelperLines + "=" + strconv.Itoa(lineCount),
		deployHelperExit + "=0",
	}
	if _, _, err := execCommand(context.Background(), t.TempDir(), env, deployHelperArgv(), emit); err != nil {
		t.Fatalf("execCommand: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), lines...)
	mu.Unlock()

	shortLines := 0
	longLineSeen := false
	for _, line := range got {
		if len(line) > maxStreamLineChars+len("…") {
			t.Errorf("a relayed line is %d bytes, want at most the %d-byte cap plus the marker",
				len(line), maxStreamLineChars)
		}
		switch {
		case strings.HasPrefix(line, "line "):
			shortLines++
		case strings.HasPrefix(line, "LLLL"):
			longLineSeen = true
			if !strings.HasSuffix(line, "…") {
				t.Errorf("the over-long line carries no truncation marker: %d bytes", len(line))
			}
			if want := maxStreamLineChars + len("…"); len(line) != want {
				t.Errorf("the over-long line is %d bytes, want the cap plus the marker: %d", len(line), want)
			}
		}
	}
	if shortLines != lineCount {
		t.Errorf("relayed %d of the %d short lines, want none dropped", shortLines, lineCount)
	}
	if !longLineSeen {
		t.Error("the over-long line was never relayed")
	}
}

// TestStreamWriterBoundsAnUnterminatedLine checks the memory half of the line
// cap: bytes past the cap of a line still being written are dropped as they
// arrive instead of being buffered until a newline turns up, so a command that
// writes without one — or one unbounded line — cannot grow the buffer past the
// cap, and the line is still relayed marked as truncated. The write is reported
// as accepted, not short, because truncation is deliberate.
func TestStreamWriterBoundsAnUnterminatedLine(t *testing.T) {
	var mu sync.Mutex
	var got []string
	lw := &lineWriter{
		mu: &mu,
		emit: func(_, line string) error {
			got = append(got, line)
			return nil
		},
		max: 8,
	}
	out := lw.withStream("stdout")

	for i := 0; i < 1024; i++ {
		n, err := out.Write([]byte("abcdefghij"))
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if n != 10 {
			t.Fatalf("write %d reported %d bytes, want the whole 10 written", i, n)
		}
		if len(out.buf) > 8 {
			t.Fatalf("buffer holds %d bytes after write %d, want at most the 8-byte cap", len(out.buf), i)
		}
	}
	if len(got) != 0 {
		t.Fatalf("relayed %q before any newline, want nothing", got)
	}
	if _, err := out.Write([]byte("\nnext\n")); err != nil {
		t.Fatalf("write newline: %v", err)
	}
	if err := lw.flushAll(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	want := []string{"abcdefgh…", "next"}
	if len(got) != len(want) {
		t.Fatalf("relayed %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
}
