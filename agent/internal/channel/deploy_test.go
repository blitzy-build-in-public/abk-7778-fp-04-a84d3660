package channel

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
// host running these tests does not have.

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

// fixture is a bare remote with two commits and a checkout sitting on the first.
type fixture struct {
	remote   string
	checkout string
	first    string
	second   string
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
	return fixture{remote: remote, checkout: checkout, first: first, second: second}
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
// service-restart command is recorded instead of run.
func (r *recorder) exec(ctx context.Context, dir string, _ []string, argv []string, emit emitter) error {
	r.calls.Add(1)
	r.mu.Lock()
	argvCopy := append([]string(nil), argv...)
	r.argv = append(r.argv, argvCopy)
	r.dirs = append(r.dirs, dir)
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
			return ctx.Err()
		}
	}
	if failOn != "" && len(argv) > 0 && argv[0] == failOn {
		_ = line("stderr", argv[0]+": failed to restart the service")
		return errors.New("exit status 1")
	}
	_ = line("stdout", argv[0]+" ran")
	return nil
}

// realGit runs one git command with both streams relayed, exactly as the
// production boundary does.
func realGit(ctx context.Context, dir string, argv []string, emit emitter) error {
	if len(argv) == 0 || argv[0] != "git" {
		return errors.New("not a git command")
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), gitEnv...)
	var mu sync.Mutex
	lw := &lineWriter{mu: &mu, emit: emit, max: maxStreamLineChars}
	cmd.Stdout = lw.withStream("stdout")
	cmd.Stderr = lw.withStream("stderr")
	err := cmd.Run()
	_ = lw.flushAll()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return fmt.Errorf("exit status %d", exitErr.ExitCode())
		}
		return err
	}
	return nil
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
	want := []string{
		"docker", "compose", "-f", target.ComposeFile, "up", "-d", "--no-deps", "demo",
	}
	if strings.Join(restarts[0], " ") != strings.Join(want, " ") {
		t.Errorf("restart argv = %v, want %v", restarts[0], want)
	}
	// Every command ran in the checkout.
	rec.mu.Lock()
	dirs := append([]string(nil), rec.dirs...)
	rec.mu.Unlock()
	for _, dir := range dirs {
		if dir != fx.checkout {
			t.Errorf("a command ran in %q, want %q", dir, fx.checkout)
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
	if got := rec.calls.Load(); got != 0 {
		t.Errorf("%d commands ran for refused rollbacks, want 0", got)
	}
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
	if got := rec.calls.Load(); got != 0 {
		t.Errorf("%d commands ran for a refused systemd target, want 0", got)
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want it left at %s", got, fx.first)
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
	d.exec = func(ctx context.Context, dir string, extraEnv []string, argv []string, emit emitter) error {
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

// TestRunFailsWhenTheRevisionDoesNotExist checks that a deploy aimed at an
// unknown ref ends as a failed result with the checkout untouched.
func TestRunFailsWhenTheRevisionDoesNotExist(t *testing.T) {
	fx := newFixture(t)
	rec := newRecorder()
	target := fx.composeTarget()
	d := NewDeployer([]config.DeploymentTarget{target}, quietLogger(), func() bool { return false })
	d.exec = rec.exec

	lines := &sink{}
	result, err := d.Run(context.Background(), target, DeployRequest{
		TargetID: "1", Revision: "does-not-exist", RequestID: "rev-missing",
	}, lines.emit)
	if err != nil {
		t.Fatalf("Run returned a protocol error for an unknown ref: %v", err)
	}
	if result.Status != "failed" {
		t.Fatalf("status = %q, want failed", result.Status)
	}
	if result.FromSHA != fx.first {
		t.Errorf("from_sha = %q, want %q", result.FromSHA, fx.first)
	}
	if result.ToSHA != "" {
		t.Errorf("to_sha = %q, want empty for a run that landed nothing", result.ToSHA)
	}
	if result.Error == "" {
		t.Error("a failed result carries no error text")
	}
	if got := runGit(t, fx.checkout, "rev-parse", "HEAD"); got != fx.first {
		t.Errorf("checkout HEAD = %s, want %s", got, fx.first)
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
		"main.lock",
		"branch name",
		"main;rm -rf /",
		"$(id)",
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
	if got := rec.calls.Load(); got != 0 {
		t.Errorf("%d commands ran for refused revisions, want 0", got)
	}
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
	if got := rec.calls.Load(); got != 0 {
		t.Errorf("%d commands ran without a request id, want 0", got)
	}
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

// TestExecCommandRunsWithoutAShell checks the production process boundary: the
// argv is executed directly, both streams are relayed, and a non-zero exit is
// reported as an exit status.
func TestExecCommandRunsWithoutAShell(t *testing.T) {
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

	if err := execCommand(context.Background(), t.TempDir(), nil,
		[]string{"sh", "-c", "echo out; echo err >&2; exit 3"}, emit); err == nil {
		t.Fatal("execCommand succeeded on a failing command")
	} else if !strings.Contains(err.Error(), "exit status 3") {
		t.Errorf("error = %v, want an exit status 3", err)
	}
	joined := strings.Join(lines, "|")
	if !strings.Contains(joined, "out") || !strings.Contains(joined, "err") {
		t.Errorf("relayed lines = %q, want both streams", joined)
	}
	seen := map[string]bool{}
	for _, s := range streams {
		seen[s] = true
	}
	if !seen["stdout"] || !seen["stderr"] {
		t.Errorf("streams = %v, want both stdout and stderr named", streams)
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
