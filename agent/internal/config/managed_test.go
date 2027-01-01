package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"
)

// managed_test.go covers the config.sync half of the package and the two
// helpers the docker and channel consumers read: the anchor rule a pushed log
// source must satisfy, the effective configuration file, and the registry,
// image and label policy internal/docker enforces.

// TestEffectivePathJoinsTheStateDir pins the one place the effective file's
// location is computed.
func TestEffectivePathJoinsTheStateDir(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"/var/lib/fleetview":  "/var/lib/fleetview/config.effective.json",
		"/var/lib/fleetview/": "/var/lib/fleetview/config.effective.json",
		"/state//nested//":    "/state/nested/config.effective.json",
	}
	for dir, want := range cases {
		if got := EffectivePath(dir); got != want {
			t.Errorf("EffectivePath(%q) = %q, want %q", dir, got, want)
		}
	}
}

// TestLoadEffectiveDistinguishesAbsentCorruptAndUnreadable covers the three
// failures a startup must tell apart: an absent file is the normal first run
// (ErrNoEffectiveConfig wrapping fs.ErrNotExist), while a corrupt or unreadable
// one names its path so the operator can find it. Neither is a validation error,
// because the caller logs and falls back to the YAML configuration.
func TestLoadEffectiveDistinguishesAbsentCorruptAndUnreadable(t *testing.T) {
	t.Parallel()

	t.Run("absent", func(t *testing.T) {
		t.Parallel()

		stateDir := filepath.Join(t.TempDir(), "state")
		payload, err := LoadEffective(stateDir)
		if err == nil {
			t.Fatalf("LoadEffective(%s) = %+v, want ErrNoEffectiveConfig", stateDir, payload)
		}
		if !errors.Is(err, ErrNoEffectiveConfig) {
			t.Errorf("error %v does not wrap ErrNoEffectiveConfig", err)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("error %v does not wrap fs.ErrNotExist", err)
		}
		if !strings.Contains(err.Error(), EffectivePath(stateDir)) {
			t.Errorf("error %q does not name %s", err, EffectivePath(stateDir))
		}
		if !reflect.DeepEqual(payload, SyncPayload{}) {
			t.Errorf("payload = %+v, want the zero payload beside the error", payload)
		}
	})

	t.Run("corrupt", func(t *testing.T) {
		t.Parallel()

		stateDir := t.TempDir()
		configWriteFile(t, EffectivePath(stateDir), "{not json\n")

		_, err := LoadEffective(stateDir)
		if err == nil {
			t.Fatal("LoadEffective of a corrupt file = nil, want an error")
		}
		if errors.Is(err, ErrNoEffectiveConfig) {
			t.Errorf("error %v reports a missing file; a corrupt file is not absent", err)
		}
		if !strings.Contains(err.Error(), "decode effective configuration") {
			t.Errorf("error = %q, want it to name the decode failure", err)
		}
		if !strings.Contains(err.Error(), EffectivePath(stateDir)) {
			t.Errorf("error = %q, want it to name %s", err, EffectivePath(stateDir))
		}
	})

	t.Run("unreadable", func(t *testing.T) {
		t.Parallel()

		stateDir := t.TempDir()
		// A directory where the file goes reads as an I/O error rather than a
		// missing file, which is the branch that names the path.
		if err := os.MkdirAll(EffectivePath(stateDir), 0o700); err != nil {
			t.Fatalf("create directory at %s: %v", EffectivePath(stateDir), err)
		}

		_, err := LoadEffective(stateDir)
		if err == nil {
			t.Fatal("LoadEffective of a directory = nil, want an error")
		}
		if !strings.Contains(err.Error(), "read effective configuration") {
			t.Errorf("error = %q, want it to name the read failure", err)
		}
		if !strings.Contains(err.Error(), EffectivePath(stateDir)) {
			t.Errorf("error = %q, want it to name %s", err, EffectivePath(stateDir))
		}
	})

	t.Run("unknown fields ignored", func(t *testing.T) {
		t.Parallel()

		stateDir := t.TempDir()
		root := t.TempDir()
		configWriteFile(t, EffectivePath(stateDir), `{
  "log_sources": [{"id": "app", "path": "`+filepath.Join(root, "app.log")+`", "allowed_roots": ["`+root+`"]}],
  "service_checks": [{"id": "c", "name": "c", "kind": "tcp", "target": "127.0.0.1", "port": 80}],
  "field_from_a_later_control_plane": {"nested": true}
}`)

		payload, err := LoadEffective(stateDir)
		if err != nil {
			t.Fatalf("LoadEffective: %v", err)
		}
		if len(payload.LogSources) != 1 || payload.LogSources[0].ID != "app" {
			t.Errorf("payload.LogSources = %+v, want the one app source", payload.LogSources)
		}
		if len(payload.ServiceChecks) != 1 || payload.ServiceChecks[0].Port != 80 {
			t.Errorf("payload.ServiceChecks = %+v, want the one check", payload.ServiceChecks)
		}
	})
}

// TestApplyManagedRefusesANilReceiver covers the guard on both entry points: a
// nil configuration has no anchors and no state directory, so neither applying
// nor syncing can be meaningful.
func TestApplyManagedRefusesANilReceiver(t *testing.T) {
	t.Parallel()

	var cfg *Config
	if next, rejected, err := cfg.ApplyManaged(SyncPayload{}); err == nil || !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("nil ApplyManaged = (%+v, %+v, %v), want a rejection wrapping ErrInvalidConfig", next, rejected, err)
	}
	if next, rejected, err := cfg.ApplySync([]byte(`{}`)); err == nil || !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("nil ApplySync = (%+v, %+v, %v), want a rejection wrapping ErrInvalidConfig", next, rejected, err)
	}
}

// TestApplyManagedTakesItsAnchorsFromAnUnvalidatedConfig proves the anchors are
// never taken from the payload: a configuration that was built in code and
// never validated still grants exactly the roots its own log sources declare
// and the deployable paths its own targets declare, and nothing more. A host
// that configured no deployment target grants no deployable path.
func TestApplyManagedTakesItsAnchorsFromAnUnvalidatedConfig(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	if cfg.anchors != nil || cfg.deploymentAnchors != nil {
		t.Fatalf("anchors = %v / %v on a hand-built config, want nil before any validation", cfg.anchors, cfg.deploymentAnchors)
	}

	payload := SyncPayload{LogSources: []LogSource{{
		ID:           "access",
		Path:         filepath.Join(root, "access.log"),
		AllowedRoots: []string{root},
	}}}
	next, rejected, err := cfg.ApplyManaged(payload)
	if err != nil {
		t.Fatalf("ApplyManaged: %v", err)
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplyManaged rejected %+v, want the anchored source admitted", rejected)
	}
	if len(next.LogSources) != 1 || next.LogSources[0].ID != "access" {
		t.Errorf("next.LogSources = %+v, want the pushed access source", next.LogSources)
	}
	if len(next.anchors) != 1 || next.anchors[0] != root {
		t.Errorf("next.anchors = %v, want [%s] captured from the receiver's own sources", next.anchors, root)
	}
	if next.deploymentAnchors == nil || len(next.deploymentAnchors) != 0 {
		t.Errorf("next.deploymentAnchors = %v, want an empty non-nil grant: no local target granted any path", next.deploymentAnchors)
	}
}

// TestApplyManagedRefusesEveryOutOfAnchorShape walks the anchor rule from both
// sides: a pushed path must sit inside a locally granted root, and so must every
// root the push names for itself — without the second half a compromised
// control plane could push allowed_roots: ["/"] and read anything. Every shape
// is refused entry by entry: the push is not an error, the entry is left out of
// the admitted list and reported as one Rejection naming the member it broke.
func TestApplyManagedRefusesEveryOutOfAnchorShape(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	outside := t.TempDir()
	loopRoot := filepath.Join(root, "loop-a")
	mustSymlinkLogPath(t, "loop-b", filepath.Join(root, "loop-a"))
	mustSymlinkLogPath(t, "loop-a", filepath.Join(root, "loop-b"))

	// The loop is granted as a local anchor so a pushed source naming it reaches
	// the resolution step rather than the containment check.
	base := func(t *testing.T, anchors ...string) *Config {
		t.Helper()
		cfg := configBaseConfig(root)
		cfg.LogSources = make([]LogSource, 0, len(anchors))
		for i, anchor := range anchors {
			cfg.LogSources = append(cfg.LogSources, LogSource{
				ID:           "local-" + string(rune('a'+i)),
				Path:         filepath.Join(root, "local.log"),
				AllowedRoots: []string{anchor},
			})
		}
		return cfg
	}

	cases := []struct {
		name     string
		anchors  []string
		payload  SyncPayload
		wantText []string
	}{
		{
			name:    "relative path",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: "var/log/app.log", AllowedRoots: []string{root},
			}}},
			wantText: []string{"log_sources[0].path", "must be an absolute path"},
		},
		{
			name:    "path with a dot-dot element",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: root + "/../app.log", AllowedRoots: []string{root},
			}}},
			wantText: []string{"log_sources[0].path", `must not contain a ".." element`},
		},
		{
			name:    "path outside the local anchors",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(outside, "app.log"), AllowedRoots: []string{outside},
			}}},
			wantText: []string{"log_sources[0].path", "outside the locally granted roots"},
		},
		{
			name:    "path against an anchor that cannot be resolved",
			anchors: []string{loopRoot},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(loopRoot, "app.log"), AllowedRoots: []string{loopRoot},
			}}},
			wantText: []string{"log_sources[0].path", "cannot be resolved against the locally granted roots"},
		},
		{
			name:    "relative allowed root",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{"var/log"},
			}}},
			wantText: []string{"log_sources[0].allowed_roots[0]", "must be an absolute path"},
		},
		{
			name:    "allowed root with a dot-dot element",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root + "/../elsewhere"},
			}}},
			wantText: []string{"log_sources[0].allowed_roots[0]", `must not contain a ".." element`},
		},
		{
			name:    "allowed root outside the local anchors",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root, outside},
			}}},
			wantText: []string{"log_sources[0].allowed_roots[1]", "outside the locally granted roots"},
		},
		{
			name:    "allowed root that cannot be resolved",
			anchors: []string{root, loopRoot},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{loopRoot},
			}}},
			wantText: []string{"log_sources[0].allowed_roots[0]", "cannot be resolved against the locally granted roots"},
		},
		{
			name:    "path escaping through a pushed root granted as /",
			anchors: []string{root},
			payload: SyncPayload{LogSources: []LogSource{{
				ID: "pushed", Path: filepath.Join(outside, "app.log"), AllowedRoots: []string{"/"},
			}}},
			wantText: []string{"log_sources[0].path", "outside the locally granted roots"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := base(t, tc.anchors...)
			next, rejected, err := cfg.ApplyManaged(tc.payload)
			if err != nil {
				t.Fatalf("ApplyManaged = %v, want the entry refused rather than the push failing", err)
			}
			if len(next.LogSources) != 0 {
				t.Errorf("admitted log sources = %+v, want the refused entry left out", next.LogSources)
			}
			if len(rejected) != 1 {
				t.Fatalf("rejections = %+v, want the one refused entry", rejected)
			}
			if rejected[0].List != ListLogSources || rejected[0].Index != 0 || rejected[0].ID != "pushed" {
				t.Errorf("rejection = %+v, want list %q, index 0 and id %q", rejected[0], ListLogSources, "pushed")
			}
			for _, want := range tc.wantText {
				if !strings.Contains(rejected[0].Reason, want) {
					t.Errorf("rejection reason %q does not name %q", rejected[0].Reason, want)
				}
			}
			if strings.HasPrefix(rejected[0].Reason, ErrInvalidConfig.Error()) {
				t.Errorf("rejection reason %q still carries the sentinel prefix", rejected[0].Reason)
			}
		})
	}

	t.Run("a source inside its anchor is accepted", func(t *testing.T) {
		t.Parallel()

		cfg := base(t, root)
		payload := SyncPayload{LogSources: []LogSource{{
			ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root},
		}}}
		next, rejected, err := cfg.ApplyManaged(payload)
		if err != nil {
			t.Fatalf("ApplyManaged with an anchored source: %v", err)
		}
		if len(rejected) != 0 {
			t.Fatalf("ApplyManaged rejected %+v, want the anchored source admitted", rejected)
		}
		if len(next.LogSources) != 1 || next.LogSources[0].ID != "pushed" {
			t.Errorf("admitted log sources = %+v, want the pushed source", next.LogSources)
		}
	})
}

// TestApplyManagedAnchorsPushedDeploymentTargets covers the deployment half of
// the anchor rule: a pushed target's repository path and compose file must sit
// inside the paths the local deployment targets granted, so a control plane
// holding the database cannot point git or docker compose at any other path on
// the host. Each shape is refused entry by entry, the refused target is absent
// from the admitted configuration, and a target inside the granted paths is
// admitted.
func TestApplyManagedAnchorsPushedDeploymentTargets(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	local := DeploymentTarget{
		ID:          "local",
		RepoPath:    filepath.Join(root, "repo"),
		Remote:      "origin",
		Branch:      "main",
		ServiceKind: "compose",
		ServiceName: "demo",
		ComposeFile: filepath.Join(root, "repo", "docker-compose.yml"),
	}
	// granted builds a receiver whose local file grants one deployment target,
	// so the pushed target is judged against a real anchor.
	granted := func(t *testing.T) *Config {
		t.Helper()
		cfg := configBaseConfig(root)
		cfg.DeploymentTargets = []DeploymentTarget{local}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		return cfg
	}
	pushed := func(mutate func(*DeploymentTarget)) DeploymentTarget {
		target := DeploymentTarget{
			ID:          "pushed",
			RepoPath:    local.RepoPath,
			Remote:      "origin",
			Branch:      "main",
			ServiceKind: "systemd",
			ServiceName: "app.service",
		}
		mutate(&target)
		return target
	}

	cases := []struct {
		name     string
		cfg      func(*testing.T) *Config
		target   DeploymentTarget
		wantText []string
	}{
		{
			name:     "repo_path outside the granted paths",
			cfg:      granted,
			target:   pushed(func(t *DeploymentTarget) { t.RepoPath = "/etc" }),
			wantText: []string{`deployment_targets[0].repo_path "/etc" is outside the locally granted roots`},
		},
		{
			name: "repo_path of the parent directory",
			cfg:  granted,
			target: pushed(func(t *DeploymentTarget) {
				t.RepoPath = root
			}),
			wantText: []string{"deployment_targets[0].repo_path", "outside the locally granted roots"},
		},
		{
			name: "relative repo_path",
			cfg:  granted,
			target: pushed(func(t *DeploymentTarget) {
				t.RepoPath = "srv/repo"
			}),
			wantText: []string{"deployment_targets[0].repo_path", "must be an absolute path"},
		},
		{
			name: "compose_file outside the granted paths",
			cfg:  granted,
			target: pushed(func(t *DeploymentTarget) {
				t.ServiceKind = "compose"
				t.ComposeFile = "/etc/docker-compose.yml"
			}),
			wantText: []string{`deployment_targets[0].compose_file "/etc/docker-compose.yml" is outside the locally granted roots`},
		},
		{
			name: "a host that granted no deployment path admits no target",
			cfg: func(t *testing.T) *Config {
				t.Helper()
				cfg := configBaseConfig(root)
				if err := cfg.Validate(); err != nil {
					t.Fatalf("Validate: %v", err)
				}
				return cfg
			},
			target:   pushed(func(*DeploymentTarget) {}),
			wantText: []string{"deployment_targets[0].repo_path", "outside the locally granted roots []"},
		},
		{
			name: "a compose target with no compose file still names the shape rule",
			cfg:  granted,
			target: pushed(func(t *DeploymentTarget) {
				t.ServiceKind = "compose"
			}),
			wantText: []string{"deployment_targets[0].compose_file must not be empty for a compose target"},
		},
		{
			name:     "a target inside the granted paths is admitted",
			cfg:      granted,
			target:   pushed(func(*DeploymentTarget) {}),
			wantText: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := tc.cfg(t)
			next, rejected, err := cfg.ApplyManaged(SyncPayload{
				DeploymentTargets: []DeploymentTarget{tc.target},
			})
			if err != nil {
				t.Fatalf("ApplyManaged: %v", err)
			}
			if len(tc.wantText) == 0 {
				if len(rejected) != 0 {
					t.Fatalf("ApplyManaged rejected %+v, want the target admitted", rejected)
				}
				if len(next.DeploymentTargets) != 1 || next.DeploymentTargets[0].ID != tc.target.ID {
					t.Errorf("admitted targets = %+v, want the pushed target", next.DeploymentTargets)
				}
				return
			}
			if len(next.DeploymentTargets) != 0 {
				t.Errorf("admitted targets = %+v, want the refused target left out", next.DeploymentTargets)
			}
			if len(rejected) != 1 {
				t.Fatalf("rejections = %+v, want the one refused target", rejected)
			}
			if rejected[0].List != ListDeploymentTargets || rejected[0].Index != 0 || rejected[0].ID != tc.target.ID {
				t.Errorf("rejection = %+v, want list %q, index 0 and id %q", rejected[0], ListDeploymentTargets, tc.target.ID)
			}
			for _, want := range tc.wantText {
				if !strings.Contains(rejected[0].Reason, want) {
					t.Errorf("rejection reason %q does not name %q", rejected[0].Reason, want)
				}
			}
		})
	}

	t.Run("a valid sibling target still applies beside a refused one", func(t *testing.T) {
		t.Parallel()

		good := pushed(func(*DeploymentTarget) {})
		bad := pushed(func(t *DeploymentTarget) {
			t.ID = "escape"
			t.RepoPath = "/etc"
		})
		next, rejected, err := granted(t).ApplyManaged(SyncPayload{
			DeploymentTargets: []DeploymentTarget{bad, good},
		})
		if err != nil {
			t.Fatalf("ApplyManaged: %v", err)
		}
		if len(next.DeploymentTargets) != 1 || next.DeploymentTargets[0].ID != good.ID {
			t.Errorf("admitted targets = %+v, want only the anchored target", next.DeploymentTargets)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListDeploymentTargets,
			Index:  0,
			ID:     "escape",
			Reason: fmt.Sprintf(`deployment_targets[0].repo_path "/etc" is outside the locally granted roots [%s %s]`, local.RepoPath, local.ComposeFile),
		})
	})
}

// TestApplyManagedRefusesAServiceCheckEntryByEntry covers the third managed
// list: a check that breaks a per-entry rule is refused and left out while the
// checks around it still apply, and the rejection names the field at fault.
func TestApplyManagedRefusesAServiceCheckEntryByEntry(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	base := configBaseConfig(root)
	if err := base.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	good := ServiceCheck{ID: "redis", Kind: "tcp", Target: "127.0.0.1", Port: 6379}
	bad := ServiceCheck{ID: "smtp", Kind: "smtp", Target: "127.0.0.1", Port: 25}

	next, rejected, err := base.ApplyManaged(SyncPayload{
		ServiceChecks: []ServiceCheck{bad, good},
	})
	if err != nil {
		t.Fatalf("ApplyManaged: %v", err)
	}
	if len(next.ServiceChecks) != 1 || next.ServiceChecks[0].ID != good.ID {
		t.Errorf("admitted checks = %+v, want only the valid check", next.ServiceChecks)
	}
	if len(rejected) != 1 {
		t.Fatalf("rejections = %+v, want the one refused check", rejected)
	}
	if rejected[0].List != ListServiceChecks || rejected[0].Index != 0 || rejected[0].ID != "smtp" {
		t.Errorf("rejection = %+v, want list %q, index 0 and id %q", rejected[0], ListServiceChecks, "smtp")
	}
	if !strings.Contains(rejected[0].Reason, `service_checks[0].kind "smtp"`) {
		t.Errorf("rejection reason = %q, want it to name the check's kind", rejected[0].Reason)
	}
}

// TestApplyManagedKeepsItsAnchorWhenAPushWouldWidenIt proves the anchors come
// from the receiver alone: a push whose target names a path the local file
// never granted is refused even when the same push would have granted it had
// the push been trusted. A second push still measures against the local grant,
// so the first push cannot have added an anchor either.
func TestApplyManagedKeepsItsAnchorWhenAPushWouldWidenIt(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	cfg.DeploymentTargets = []DeploymentTarget{{
		ID: "local", RepoPath: filepath.Join(root, "repo"), Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "demo.service",
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	escape := DeploymentTarget{
		ID: "escape", RepoPath: "/etc", Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "demo.service",
	}

	first, rejected, err := cfg.ApplyManaged(SyncPayload{DeploymentTargets: []DeploymentTarget{escape}})
	if err != nil {
		t.Fatalf("ApplyManaged: %v", err)
	}
	if len(first.DeploymentTargets) != 0 || len(rejected) != 1 {
		t.Fatalf("first push admitted %+v with %+v, want nothing admitted and one refusal", first.DeploymentTargets, rejected)
	}
	second, rejected, err := first.ApplyManaged(SyncPayload{DeploymentTargets: []DeploymentTarget{escape}})
	if err != nil {
		t.Fatalf("second ApplyManaged: %v", err)
	}
	if len(second.DeploymentTargets) != 0 || len(rejected) != 1 {
		t.Fatalf("second push admitted %+v with %+v, want the escape still refused", second.DeploymentTargets, rejected)
	}
}

// TestApplyManagedReturnsANewClonedConfig proves a push never mutates the
// receiver and never aliases the payload: the caller keeps reporting and
// collecting with the configuration it holds, and a later change to the decoded
// payload cannot reach the configuration that was validated.
func TestApplyManagedReturnsANewClonedConfig(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	cfg.Docker.ImageAllowlist = []string{`^nginx$`}
	// The local file grants the checkout the push below names, so the pushed
	// target is admitted and the cloning assertions below measure the push.
	cfg.DeploymentTargets = []DeploymentTarget{{
		ID: "app", RepoPath: filepath.Join(root, "repo"), Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "app.service",
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	before := cfg.LogSources[0]

	payload := SyncPayload{
		LogSources: []LogSource{{
			ID: "access", Path: filepath.Join(root, "access.log"), AllowedRoots: []string{root},
		}},
		DeploymentTargets: []DeploymentTarget{{
			ID: "app", RepoPath: filepath.Join(root, "repo"), Remote: "origin", Branch: "main",
			ServiceKind: "systemd", ServiceName: "app.service",
		}},
		ServiceChecks: []ServiceCheck{{ID: "nginx", Kind: "http", Target: "127.0.0.1", Port: 8080}},
	}

	next, rejected, err := cfg.ApplyManaged(payload)
	if err != nil {
		t.Fatalf("ApplyManaged: %v", err)
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplyManaged rejected %+v, want every pushed entry admitted", rejected)
	}
	if next == cfg {
		t.Fatal("ApplyManaged returned the receiver itself, want a new *Config")
	}
	if !reflect.DeepEqual(cfg.LogSources, []LogSource{before}) {
		t.Errorf("receiver LogSources = %+v, want the original %+v", cfg.LogSources, before)
	}
	if len(next.LogSources) != 1 || next.LogSources[0].ID != "access" {
		t.Errorf("next.LogSources = %+v, want the pushed source", next.LogSources)
	}
	if !reflect.DeepEqual(next.DeploymentTargets, payload.DeploymentTargets) {
		t.Errorf("next.DeploymentTargets = %+v, want %+v", next.DeploymentTargets, payload.DeploymentTargets)
	}
	if !reflect.DeepEqual(next.ServiceChecks, payload.ServiceChecks) {
		t.Errorf("next.ServiceChecks = %+v, want %+v", next.ServiceChecks, payload.ServiceChecks)
	}
	if next.BackendURL != cfg.BackendURL || next.HostID != cfg.HostID || next.Docker.SocketPath != cfg.Docker.SocketPath {
		t.Errorf("next = %+v, want the host-side fields carried over from the receiver", next)
	}

	// A payload mutated after the fact cannot reach the adopted configuration.
	payload.LogSources[0].AllowedRoots[0] = "/"
	payload.DeploymentTargets[0].Branch = "attacker"
	payload.ServiceChecks[0].Target = "10.0.0.1"
	if next.LogSources[0].AllowedRoots[0] != root {
		t.Errorf("next.LogSources[0].AllowedRoots = %v, want the cloned [%s]", next.LogSources[0].AllowedRoots, root)
	}
	if next.DeploymentTargets[0].Branch != "main" {
		t.Errorf("next.DeploymentTargets[0].Branch = %q, want the cloned main", next.DeploymentTargets[0].Branch)
	}
	if next.ServiceChecks[0].Target != "127.0.0.1" {
		t.Errorf("next.ServiceChecks[0].Target = %q, want the cloned 127.0.0.1", next.ServiceChecks[0].Target)
	}

	// An empty payload clears the managed lists and nothing else.
	cleared, clearedRejections, err := cfg.ApplyManaged(SyncPayload{})
	if err != nil {
		t.Fatalf("ApplyManaged with an empty payload: %v", err)
	}
	if len(clearedRejections) != 0 {
		t.Errorf("ApplyManaged of an empty payload rejected %+v, want none", clearedRejections)
	}
	if len(cleared.LogSources) != 0 || len(cleared.DeploymentTargets) != 0 || len(cleared.ServiceChecks) != 0 {
		t.Errorf("cleared = %+v, want every managed list emptied", cleared)
	}
}

// TestApplySyncRejectsMalformedPayload covers the decode step of a push: bytes
// that are not a JSON object are refused as an invalid configuration before
// anything is validated or persisted.
func TestApplySyncRejectsMalformedPayload(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	for _, payload := range []string{"{", "[]", `{"log_sources": "not a list"}`} {
		next, rejected, err := cfg.ApplySync([]byte(payload))
		if next != nil || rejected != nil {
			t.Errorf("ApplySync(%q) returned %+v and %+v beside the error, want neither", payload, next, rejected)
		}
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("ApplySync(%q) error = %v, want one wrapping ErrInvalidConfig", payload, err)
		}
		if !strings.Contains(err.Error(), "decode config.sync payload") {
			t.Errorf("ApplySync(%q) error = %q, want it to name the decode failure", payload, err)
		}
		if _, statErr := os.Stat(EffectivePath(cfg.StateDir)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("ApplySync(%q) touched %s: stat error = %v", payload, EffectivePath(cfg.StateDir), statErr)
		}
	}
}

// TestApplySyncReportsAPersistFailure proves a push whose write cannot land is
// reported and changes nothing: the adopted configuration is discarded, the
// receiver stays as it was, and no effective file appears.
func TestApplySyncReportsAPersistFailure(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	blocker := filepath.Join(root, "state-blocker")
	configWriteFile(t, blocker, "not a directory\n")

	cfg := configBaseConfig(root)
	cfg.StateDir = filepath.Join(blocker, "state")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	payload, err := json.Marshal(SyncPayload{LogSources: []LogSource{{
		ID: "access", Path: filepath.Join(root, "access.log"), AllowedRoots: []string{root},
	}}})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	next, rejected, err := cfg.ApplySync(payload)
	if next != nil || rejected != nil {
		t.Errorf("ApplySync returned %+v and %+v beside the error, want neither", next, rejected)
	}
	if err == nil {
		t.Fatal("ApplySync with an unwritable state dir = nil, want the persist error")
	}
	if !strings.Contains(err.Error(), "write effective configuration") {
		t.Errorf("error = %q, want it to name the failed write", err)
	}
	if len(cfg.LogSources) != 1 || cfg.LogSources[0].ID != "app" {
		t.Errorf("receiver LogSources = %+v, want the original app source", cfg.LogSources)
	}
	if _, statErr := os.Stat(cfg.StateDir); statErr == nil {
		t.Errorf("state dir %s exists, want nothing written", cfg.StateDir)
	}
}

// TestApplySyncRejectsUnknownPayloadFields proves the push decode is strict:
// the payload is the managed configuration object itself, so a key the agent
// does not declare — at the top level, inside a managed entry, or as the
// wrapper of a reshaped push — fails the push instead of being ignored, and the
// receiver and the effective file keep the configuration they already hold. A
// payload decoded to its zero value would clear all three managed lists.
func TestApplySyncRejectsUnknownPayloadFields(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	access := `{"id": "access", "path": "` + filepath.Join(root, "access.log") +
		`", "allowed_roots": ["` + root + `"]}`

	// One accepted push first, so the effective file exists and every rejected
	// push below is measured against a configuration already persisted.
	if _, rejected, err := cfg.ApplySync([]byte(`{"log_sources": [` + access + `]}`)); err != nil {
		t.Fatalf("ApplySync of the accepted payload: %v", err)
	} else if len(rejected) != 0 {
		t.Fatalf("ApplySync of the accepted payload rejected %+v, want none", rejected)
	}
	before, err := os.ReadFile(EffectivePath(cfg.StateDir))
	if err != nil {
		t.Fatalf("read effective file: %v", err)
	}

	cases := map[string]struct {
		payload string
		want    string
	}{
		"unknown top-level field": {
			payload: `{"log_sources": [` + access + `], "field_from_a_later_control_plane": 7}`,
			want:    "field_from_a_later_control_plane",
		},
		"wrapped under config": {
			payload: `{"config": {"log_sources": [` + access + `]}}`,
			want:    `unknown field "config"`,
		},
		"unknown field inside a managed entry": {
			payload: `{"log_sources": [{"id": "access", "path": "` + filepath.Join(root, "access.log") +
				`", "allowed_roots": ["` + root + `"], "rotation": "daily"}]}`,
			want: "rotation",
		},
		"trailing data after the object": {
			payload: `{"log_sources": [` + access + `]} {"log_management": true}`,
			want:    "trailing data after payload",
		},
		"second empty object after the payload": {
			payload: `{"log_sources": [` + access + `]} {}`,
			want:    "unexpected trailing value",
		},
		"bare null": {
			payload: `null`,
			want:    "payload must be a JSON object",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			next, rejected, err := cfg.ApplySync([]byte(tc.payload))
			if next != nil || rejected != nil {
				t.Errorf("ApplySync(%s) returned %+v and %+v beside the error, want neither", tc.payload, next, rejected)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("ApplySync(%s) error = %v, want one wrapping ErrInvalidConfig", tc.payload, err)
			}
			for _, want := range []string{"decode config.sync payload", tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("ApplySync(%s) error = %q, want it to contain %q", tc.payload, err, want)
				}
			}
			if len(cfg.LogSources) != 1 || cfg.LogSources[0].ID != "app" {
				t.Errorf("receiver LogSources = %+v, want the original app source", cfg.LogSources)
			}
			after, readErr := os.ReadFile(EffectivePath(cfg.StateDir))
			if readErr != nil {
				t.Fatalf("re-read effective file: %v", readErr)
			}
			if string(after) != string(before) {
				t.Errorf("effective file changed after a rejected push:\nbefore: %s\nafter:  %s", before, after)
			}
		})
	}

	// Strictness refuses keys the agent does not know, not an explicitly emptied
	// configuration: a payload naming all three lists as empty still clears them.
	cleared, clearedRejections, err := cfg.ApplySync([]byte(`{"log_sources": [], "deployment_targets": [], "service_checks": []}`))
	if err != nil {
		t.Fatalf("ApplySync of an explicitly emptied payload: %v", err)
	}
	if len(clearedRejections) != 0 {
		t.Errorf("ApplySync of an explicitly emptied payload rejected %+v, want none", clearedRejections)
	}
	if len(cleared.LogSources) != 0 || len(cleared.DeploymentTargets) != 0 || len(cleared.ServiceChecks) != 0 {
		t.Errorf("cleared = %+v, want every managed list emptied", cleared)
	}
}

// TestDockerAllowlistResolvesDefaultsAndCompiledPatterns covers the helper the
// docker package consumes: a zero Docker block still yields the default socket
// and registry, a validated block hands over the patterns Validate already
// compiled, an unvalidated one compiles its own, and a defective pattern or
// label filter is refused rather than dropped.
func TestDockerAllowlistResolvesDefaultsAndCompiledPatterns(t *testing.T) {
	t.Parallel()

	t.Run("zero value", func(t *testing.T) {
		t.Parallel()

		got, err := Docker{}.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if got.SocketPath != DefaultDockerSocketPath {
			t.Errorf("SocketPath = %q, want %q", got.SocketPath, DefaultDockerSocketPath)
		}
		if !reflect.DeepEqual(got.Registries, []string{DefaultRegistry}) {
			t.Errorf("Registries = %v, want [%s]", got.Registries, DefaultRegistry)
		}
		if got.Images != nil {
			t.Errorf("Images = %v, want nil for an empty image allowlist", got.Images)
		}
		if got.ContainerLabels == nil || len(got.ContainerLabels) != 0 {
			t.Errorf("ContainerLabels = %v, want an empty non-nil map", got.ContainerLabels)
		}
	})

	t.Run("validated block hands over the compiled patterns", func(t *testing.T) {
		t.Parallel()

		root := t.TempDir()
		cfg := configBaseConfig(root)
		cfg.Docker.RegistryAllowlist = []string{"docker.io", "ghcr.io"}
		cfg.Docker.ImageAllowlist = []string{`^nginx:[0-9.]+$`, `^ghcr\.io/team/app$`}
		cfg.Docker.ContainerLabelFilter = "fleetview.host=sim-a, fleetview.role=web"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}

		got, err := cfg.Docker.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if got.SocketPath != DefaultDockerSocketPath {
			t.Errorf("SocketPath = %q, want the configured %q", got.SocketPath, DefaultDockerSocketPath)
		}
		if !reflect.DeepEqual(got.Registries, cfg.Docker.RegistryAllowlist) {
			t.Errorf("Registries = %v, want %v", got.Registries, cfg.Docker.RegistryAllowlist)
		}
		if len(got.Images) != 2 {
			t.Fatalf("Images = %v, want two compiled patterns", got.Images)
		}
		for i := range got.Images {
			if got.Images[i] != cfg.Docker.compiledImages[i] {
				t.Errorf("Images[%d] is not the pattern Validate compiled", i)
			}
		}
		want := map[string]string{"fleetview.host": "sim-a", "fleetview.role": "web"}
		if !reflect.DeepEqual(got.ContainerLabels, want) {
			t.Errorf("ContainerLabels = %v, want %v", got.ContainerLabels, want)
		}

		// The returned slices are copies: a caller writing to them does not
		// change the configuration.
		got.Registries[0] = "evil.example"
		got.Images[0] = regexp.MustCompile(`.*`)
		if cfg.Docker.RegistryAllowlist[0] != "docker.io" {
			t.Errorf("Docker.RegistryAllowlist = %v, want it unchanged by a write to the returned slice", cfg.Docker.RegistryAllowlist)
		}
		if cfg.Docker.compiledImages[0] == got.Images[0] {
			t.Error("returned Images slice aliases the configuration's compiled patterns")
		}
	})

	t.Run("unvalidated block compiles its own patterns", func(t *testing.T) {
		t.Parallel()

		docker := Docker{ImageAllowlist: []string{`^redis:[0-9]+$`}}
		got, err := docker.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if len(got.Images) != 1 || got.Images[0].String() != `^redis:[0-9]+$` {
			t.Fatalf("Images = %v, want the one compiled pattern", got.Images)
		}
		if !got.Images[0].MatchString("redis:7") {
			t.Errorf("compiled pattern %v does not match redis:7", got.Images[0])
		}
		if docker.compiledImages != nil {
			t.Error("Allowlist wrote its compiled patterns back onto the Docker block")
		}
	})

	t.Run("empty image allowlist drops any stale compiled patterns", func(t *testing.T) {
		t.Parallel()

		docker := Docker{compiledImages: []*regexp.Regexp{regexp.MustCompile(`^stale$`)}}
		got, err := docker.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if got.Images != nil {
			t.Errorf("Images = %v, want nil for an empty image allowlist", got.Images)
		}
	})

	t.Run("defective pattern", func(t *testing.T) {
		t.Parallel()

		_, err := Docker{ImageAllowlist: []string{`[unclosed`}}.Allowlist()
		configAssertInvalid(t, err, "docker.image_allowlist[0]", "is not a valid regular expression")
	})

	t.Run("defective label filter", func(t *testing.T) {
		t.Parallel()

		_, err := Docker{ContainerLabelFilter: "novalue"}.Allowlist()
		configAssertInvalid(t, err, "docker.container_label_filter", "must be a key=value pair")
	})
}

// TestParseLabelFilter covers the label filter grammar: comma-separated
// key=value pairs with surrounding whitespace trimmed, an empty filter meaning
// the whole daemon, and every malformed shape refused so a typo cannot widen
// the filter.
func TestParseLabelFilter(t *testing.T) {
	t.Parallel()

	accepted := []struct {
		filter string
		want   map[string]string
	}{
		{"", map[string]string{}},
		{"   ", map[string]string{}},
		{"a=b", map[string]string{"a": "b"}},
		{"a=b,c=d", map[string]string{"a": "b", "c": "d"}},
		{" fleetview.host = sim-a , fleetview.role = web ", map[string]string{
			"fleetview.host": "sim-a", "fleetview.role": "web",
		}},
		{"a=", map[string]string{"a": ""}},
		{"a=b=c", map[string]string{"a": "b=c"}},
	}
	for _, tc := range accepted {
		t.Run("accepts "+tc.filter, func(t *testing.T) {
			t.Parallel()

			got, err := parseLabelFilter(tc.filter)
			if err != nil {
				t.Fatalf("parseLabelFilter(%q) = %v, want %v", tc.filter, err, tc.want)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("parseLabelFilter(%q) = %v, want %v", tc.filter, got, tc.want)
			}
		})
	}

	refused := []struct {
		filter   string
		wantText []string
	}{
		{"novalue", []string{"segment 1", "must be a key=value pair"}},
		{"a=b,broken", []string{"segment 2", "must be a key=value pair"}},
		{"=sim-a", []string{"empty key"}},
		{"fleetview host=sim-a", []string{"key containing whitespace"}},
	}
	for _, tc := range refused {
		t.Run("refuses "+tc.filter, func(t *testing.T) {
			t.Parallel()

			got, err := parseLabelFilter(tc.filter)
			if err == nil {
				t.Fatalf("parseLabelFilter(%q) = %v, want a rejection", tc.filter, got)
			}
			if got != nil {
				t.Errorf("parseLabelFilter(%q) returned %v beside the error, want nil", tc.filter, got)
			}
			for _, text := range tc.wantText {
				if !strings.Contains(err.Error(), text) {
					t.Errorf("error %q does not name %q", err, text)
				}
			}
		})
	}
}

// TestPTYLimitsAppliesDefaults proves the channel's session limits are never
// zero: an unset or nonsensical field is replaced by the documented default,
// while a configured one is handed over unchanged.
func TestPTYLimitsAppliesDefaults(t *testing.T) {
	t.Parallel()

	zero := PTY{}.Limits()
	if zero.Shell != DefaultPTYShell {
		t.Errorf("zero PTY shell = %q, want %q", zero.Shell, DefaultPTYShell)
	}
	if zero.IdleTimeout != DefaultPTYIdleTimeout {
		t.Errorf("zero PTY idle timeout = %s, want %s", zero.IdleTimeout, DefaultPTYIdleTimeout)
	}
	if zero.MaxSessions != DefaultPTYMaxSessions {
		t.Errorf("zero PTY max sessions = %d, want %d", zero.MaxSessions, DefaultPTYMaxSessions)
	}

	negative := PTY{IdleTimeout: Duration(-time.Minute), MaxSessions: -3}.Limits()
	if negative.IdleTimeout != DefaultPTYIdleTimeout {
		t.Errorf("negative idle timeout = %s, want the default %s", negative.IdleTimeout, DefaultPTYIdleTimeout)
	}
	if negative.MaxSessions != DefaultPTYMaxSessions {
		t.Errorf("negative max sessions = %d, want the default %d", negative.MaxSessions, DefaultPTYMaxSessions)
	}

	configured := PTY{Shell: "/bin/bash", IdleTimeout: Duration(5 * time.Minute), MaxSessions: 4}.Limits()
	want := PTYLimits{Shell: "/bin/bash", IdleTimeout: 5 * time.Minute, MaxSessions: 4}
	if configured != want {
		t.Errorf("configured limits = %+v, want %+v", configured, want)
	}
}
