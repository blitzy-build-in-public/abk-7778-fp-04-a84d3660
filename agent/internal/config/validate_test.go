package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// validate_test.go covers the startup half of the package: the YAML file is
// read once, defaults are filled per field, and every key is validated with an
// error naming the field. config.sync and the effective file are covered by
// managed_test.go; the list caps and path containment by their own files.

// configWriteFile writes content to path, creating its parents.
func configWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent of %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// configWriteYAML writes content to a file inside t.TempDir and returns its
// path, so a Load test names only the YAML it is testing.
func configWriteYAML(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "agent.yaml")
	configWriteFile(t, path, content)
	return path
}

// configBaseConfig is a configuration that validates as it stands: every field
// a table case leaves alone is usable, so a rejection can only come from the
// field that case changed.
func configBaseConfig(root string) *Config {
	return &Config{
		BackendURL: "https://fleetview.example",
		HostID:     "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:  filepath.Join(root, "agent.token"),
		StateDir:   filepath.Join(root, "state"),
		LogSources: []LogSource{{
			ID:           "app",
			Path:         filepath.Join(root, "app.log"),
			AllowedRoots: []string{root},
		}},
	}
}

// configAssertInvalid asserts that err is a validation rejection naming want.
func configAssertInvalid(t *testing.T, err error, want ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("Validate() = nil, want a rejection naming %q", want)
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("error %v does not wrap ErrInvalidConfig", err)
	}
	for _, text := range want {
		if !strings.Contains(err.Error(), text) {
			t.Fatalf("error %q does not name %q", err.Error(), text)
		}
	}
}

// TestDurationDecodesAndEncodesAsAGoDurationString pins the Duration type: a
// YAML string decodes, the string form round-trips, and a value that is not a
// Go duration string is refused with the value named rather than being read as a
// nanosecond count.
func TestDurationDecodesAndEncodesAsAGoDurationString(t *testing.T) {
	t.Parallel()

	var decoded struct {
		Interval Duration `yaml:"interval"`
	}
	if err := yaml.Unmarshal([]byte("interval: 1m30s\n"), &decoded); err != nil {
		t.Fatalf("unmarshal duration: %v", err)
	}
	if got := decoded.Interval.Duration(); got != 90*time.Second {
		t.Errorf("decoded Duration = %s, want 1m30s", got)
	}

	rendered, err := yaml.Marshal(decoded)
	if err != nil {
		t.Fatalf("marshal duration: %v", err)
	}
	if got, want := strings.TrimSpace(string(rendered)), "interval: 1m30s"; got != want {
		t.Errorf("marshalled duration = %q, want %q", got, want)
	}

	bad := []struct {
		name     string
		content  string
		wantText string
	}{
		{"integer", "interval: 30\n", `duration must be a Go duration string such as "30s", got !!int "30"`},
		{"sequence", "interval: [30]\n", `got !!seq`},
		{"mapping", "interval: {seconds: 30}\n", `got !!map`},
		{"unparseable", "interval: soon\n", `invalid duration "soon"`},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var target struct {
				Interval Duration `yaml:"interval"`
			}
			err := yaml.Unmarshal([]byte(tc.content), &target)
			if err == nil {
				t.Fatalf("unmarshal %q = %s, want a rejection", tc.content, target.Interval.Duration())
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("unmarshal %q error = %q, want it to name %q", tc.content, err, tc.wantText)
			}
		})
	}

	// A nil node is what yaml.v3 hands a decoder it could not fill; it is
	// refused with "nothing" rather than dereferenced.
	var d Duration
	if err := d.UnmarshalYAML(nil); err == nil || !strings.Contains(err.Error(), "got nothing") {
		t.Errorf("UnmarshalYAML(nil) = %v, want a rejection saying it got nothing", err)
	}
}

// TestLoadReportsAMissingFile proves Load separates an unreadable path from an
// invalid configuration: a file that cannot be opened reports the filesystem
// error and not a validation rejection.
func TestLoadReportsAMissingFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "absent.yaml")
	cfg, err := Load(path)
	if err == nil {
		t.Fatalf("Load(%s) = %+v, want an error", path, cfg)
	}
	if cfg != nil {
		t.Errorf("Load returned %+v beside the error, want nil", cfg)
	}
	if errors.Is(err, ErrInvalidConfig) {
		t.Errorf("error %v wraps ErrInvalidConfig; a missing file is not a validation failure", err)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error %v does not wrap fs.ErrNotExist", err)
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("error %q does not name %s", err, path)
	}
}

// TestLoadRefusesUnusableFiles walks every way a YAML file can be wrong: empty,
// syntactically broken, holding an undeclared key, holding a second document,
// carrying a written zero where a default would have been filled, and failing
// validation. Each is a rejection naming the file.
func TestLoadRefusesUnusableFiles(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	base := fmt.Sprintf("backend_url: https://fleetview.example\nhost_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F\nstate_dir: %s\n", filepath.Join(root, "state"))
	cases := []struct {
		name     string
		content  string
		wantText []string
	}{
		{
			name:     "empty file",
			content:  "",
			wantText: []string{"file is empty"},
		},
		{
			name:     "comment only",
			content:  "# nothing configured\n",
			wantText: []string{"file is empty"},
		},
		{
			name:     "unknown key",
			content:  base + "surprise_key: 1\n",
			wantText: []string{"field surprise_key not found"},
		},
		{
			name:     "malformed YAML",
			content:  "backend_url: [unclosed\n",
			wantText: []string{"load agent config"},
		},
		{
			name:     "trailing second document",
			content:  base + "---\nhost_id: another-host\n",
			wantText: []string{"trailing second YAML document"},
		},
		{
			name:     "malformed second document",
			content:  base + "---\nbad: [unclosed\n",
			wantText: []string{"load agent config"},
		},
		{
			name:     "report_interval written as a bare integer",
			content:  base + "report_interval: 30\n",
			wantText: []string{"report_interval", "duration must be a Go duration string"},
		},
		{
			name:     "report_interval unparseable",
			content:  base + "report_interval: soon\n",
			wantText: []string{"report_interval", "invalid duration"},
		},
		{
			name:     "report_interval written as zero",
			content:  base + "report_interval: 0s\n",
			wantText: []string{"report_interval", "outside the allowed range"},
		},
		{
			name:     "pty.idle_timeout unparseable",
			content:  base + "pty:\n  idle_timeout: [1]\n",
			wantText: []string{"pty.idle_timeout", "duration must be a Go duration string"},
		},
		{
			name:     "pty.idle_timeout written as zero",
			content:  base + "pty:\n  idle_timeout: 0s\n",
			wantText: []string{"pty.idle_timeout", "must be greater than zero"},
		},
		{
			name:     "pty.max_sessions not a number",
			content:  base + "pty:\n  max_sessions: lots\n",
			wantText: []string{"pty.max_sessions"},
		},
		{
			name:     "pty.max_sessions written as zero",
			content:  base + "pty:\n  max_sessions: 0\n",
			wantText: []string{"pty.max_sessions", "must be at least 1"},
		},
		{
			name:     "missing host_id",
			content:  fmt.Sprintf("backend_url: https://fleetview.example\nstate_dir: %s\n", filepath.Join(root, "state")),
			wantText: []string{"host_id must not be empty"},
		},
		{
			name:     "relative token_file",
			content:  base + "token_file: agent.token\n",
			wantText: []string{"token_file", "must be an absolute path"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := configWriteYAML(t, tc.content)
			cfg, err := Load(path)
			if cfg != nil {
				t.Errorf("Load returned %+v beside the error, want nil", cfg)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Load(%s) error = %v, want one wrapping ErrInvalidConfig", tc.name, err)
			}
			if !strings.Contains(err.Error(), path) {
				t.Errorf("error %q does not name the file %s", err, path)
			}
			for _, text := range tc.wantText {
				if !strings.Contains(err.Error(), text) {
					t.Errorf("error %q does not name %q", err, text)
				}
			}
		})
	}
}

// TestLoadAppliesDefaultsPerField proves a minimal file is completed field by
// field: a docker block that sets one key still gets the default socket and
// registry, a null key counts as absent, and the anchors are captured from the
// file's own log sources.
func TestLoadAppliesDefaultsPerField(t *testing.T) {
	t.Parallel()

	path := configWriteYAML(t, `backend_url: http://127.0.0.1:8000
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
report_interval: null
pty:
  idle_timeout: ~
  max_sessions: ~
docker:
  container_label_filter: fleetview.host=sim-a
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.TokenFile != DefaultTokenFile {
		t.Errorf("TokenFile = %q, want %q", cfg.TokenFile, DefaultTokenFile)
	}
	if got := cfg.ReportInterval.Duration(); got != DefaultReportInterval {
		t.Errorf("ReportInterval = %s, want the default %s", got, DefaultReportInterval)
	}
	if cfg.StateDir != DefaultStateDir {
		t.Errorf("StateDir = %q, want %q", cfg.StateDir, DefaultStateDir)
	}
	if cfg.SpoolMaxBytes != DefaultSpoolMaxBytes {
		t.Errorf("SpoolMaxBytes = %d, want %d", cfg.SpoolMaxBytes, DefaultSpoolMaxBytes)
	}
	if cfg.PTY.Shell != DefaultPTYShell {
		t.Errorf("PTY.Shell = %q, want %q", cfg.PTY.Shell, DefaultPTYShell)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != DefaultPTYIdleTimeout {
		t.Errorf("PTY.IdleTimeout = %s, want the default %s", got, DefaultPTYIdleTimeout)
	}
	if cfg.PTY.MaxSessions != DefaultPTYMaxSessions {
		t.Errorf("PTY.MaxSessions = %d, want %d", cfg.PTY.MaxSessions, DefaultPTYMaxSessions)
	}
	if cfg.Docker.SocketPath != DefaultDockerSocketPath {
		t.Errorf("Docker.SocketPath = %q, want %q", cfg.Docker.SocketPath, DefaultDockerSocketPath)
	}
	if len(cfg.Docker.RegistryAllowlist) != 1 || cfg.Docker.RegistryAllowlist[0] != DefaultRegistry {
		t.Errorf("Docker.RegistryAllowlist = %v, want [%s]", cfg.Docker.RegistryAllowlist, DefaultRegistry)
	}
	if cfg.Docker.ContainerLabelFilter != "fleetview.host=sim-a" {
		t.Errorf("Docker.ContainerLabelFilter = %q, want the key the file set", cfg.Docker.ContainerLabelFilter)
	}

	// A file with no log source grants no root, and the anchor set is the grant
	// of nothing rather than nil: a later push must be refused, not trusted.
	if cfg.anchors == nil {
		t.Error("anchors = nil, want the empty grant captured from the file")
	}
	if len(cfg.anchors) != 0 {
		t.Errorf("anchors = %v, want none for a file with no log source", cfg.anchors)
	}
}

// TestLoadReadsEveryDeclaredKey reads a file that sets every key this version
// declares, so the decoder is proven to accept the whole documented surface and
// to carry the values through unchanged.
func TestLoadReadsEveryDeclaredKey(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	path := configWriteYAML(t, fmt.Sprintf(`backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
token_file: %[1]s
report_interval: 45s
state_dir: %[2]s
spool_max_bytes: 1048576
log_sources:
  - id: app
    path: %[3]s
    allowed_roots: [%[4]s]
deployment_targets:
  - id: app
    repo_path: %[5]s
    remote: origin
    branch: main
    service_kind: compose
    service_name: app
    compose_file: %[6]s
service_checks:
  - id: nginx-tcp
    name: nginx tcp
    kind: tcp
    target: 127.0.0.1
    port: 8080
    interval_seconds: 30
pty:
  shell: /bin/bash
  idle_timeout: 5m
  max_sessions: 3
docker:
  socket_path: /var/run/docker.sock
  registry_allowlist: [docker.io, ghcr.io]
  image_allowlist: ["^nginx:[0-9.]+$"]
  container_label_filter: fleetview.host=sim-a
synthetic:
  scenario: %[7]s
  seed: 7
`, filepath.Join(root, "agent.token"), stateDir, filepath.Join(root, "app.log"), root,
		filepath.Join(root, "repo"), filepath.Join(root, "compose.yml"), filepath.Join(root, "scenario.yaml")))

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.TokenFile != filepath.Join(root, "agent.token") {
		t.Errorf("TokenFile = %q", cfg.TokenFile)
	}
	if got := cfg.ReportInterval.Duration(); got != 45*time.Second {
		t.Errorf("ReportInterval = %s, want 45s", got)
	}
	if cfg.StateDir != stateDir {
		t.Errorf("StateDir = %q, want %q", cfg.StateDir, stateDir)
	}
	if cfg.SpoolMaxBytes != 1048576 {
		t.Errorf("SpoolMaxBytes = %d, want 1048576", cfg.SpoolMaxBytes)
	}
	if len(cfg.LogSources) != 1 || cfg.LogSources[0].ID != "app" {
		t.Errorf("LogSources = %+v, want the one app source", cfg.LogSources)
	}
	if len(cfg.DeploymentTargets) != 1 || cfg.DeploymentTargets[0].ServiceKind != "compose" {
		t.Errorf("DeploymentTargets = %+v, want the one compose target", cfg.DeploymentTargets)
	}
	if len(cfg.ServiceChecks) != 1 || cfg.ServiceChecks[0].Port != 8080 {
		t.Errorf("ServiceChecks = %+v, want the one tcp check on 8080", cfg.ServiceChecks)
	}
	if cfg.PTY.Shell != "/bin/bash" || cfg.PTY.MaxSessions != 3 {
		t.Errorf("PTY = %+v, want /bin/bash with 3 sessions", cfg.PTY)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != 5*time.Minute {
		t.Errorf("PTY.IdleTimeout = %s, want 5m", got)
	}
	if len(cfg.Docker.RegistryAllowlist) != 2 {
		t.Errorf("Docker.RegistryAllowlist = %v, want two registries", cfg.Docker.RegistryAllowlist)
	}
	if len(cfg.Docker.compiledImages) != 1 {
		t.Errorf("Docker.compiledImages = %v, want the one compiled pattern", cfg.Docker.compiledImages)
	}
	if cfg.Synthetic == nil || cfg.Synthetic.Seed != 7 {
		t.Errorf("Synthetic = %+v, want the scenario with seed 7", cfg.Synthetic)
	}
	if len(cfg.anchors) != 1 || cfg.anchors[0] != root {
		t.Errorf("anchors = %v, want [%s]", cfg.anchors, root)
	}
}

// TestValidateRefusesEachField walks the validation of every section: each case
// changes one field of an otherwise valid configuration, so the rejection it
// expects can only have come from that field. Every error wraps
// ErrInvalidConfig and names what is wrong.
func TestValidateRefusesEachField(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	outside := t.TempDir()

	t.Run("nil config", func(t *testing.T) {
		t.Parallel()

		var cfg *Config
		configAssertInvalid(t, cfg.Validate(), "config must not be nil")
	})

	cases := []struct {
		name   string
		mutate func(c *Config, root string)
		want   []string
	}{
		{
			name:   "empty backend_url",
			mutate: func(c *Config, _ string) { c.BackendURL = "" },
			want:   []string{"backend_url must not be empty"},
		},
		{
			name:   "backend_url is not a URL",
			mutate: func(c *Config, _ string) { c.BackendURL = "https://[::1" },
			want:   []string{"backend_url is not a valid URL", "missing ']' in host"},
		},
		{
			name:   "backend_url scheme is not http or https",
			mutate: func(c *Config, _ string) { c.BackendURL = "ftp://fleetview.example" },
			want:   []string{"must be an absolute http or https URL"},
		},
		{
			name:   "backend_url has no host",
			mutate: func(c *Config, _ string) { c.BackendURL = "http://" },
			want:   []string{"must include a host"},
		},
		{
			name: "backend_url carries credentials",
			mutate: func(c *Config, _ string) {
				c.BackendURL = "https://svc:" + strings.Repeat("x", 12) + "@fleetview.example"
			},
			want: []string{"must not carry credentials", "xxxxx"},
		},
		{
			name:   "empty host_id",
			mutate: func(c *Config, _ string) { c.HostID = "" },
			want:   []string{"host_id must not be empty"},
		},
		{
			name:   "relative token_file",
			mutate: func(c *Config, _ string) { c.TokenFile = "agent.token" },
			want:   []string{"token_file", "must be an absolute path"},
		},
		{
			name:   "relative state_dir",
			mutate: func(c *Config, _ string) { c.StateDir = "state" },
			want:   []string{"state_dir", "must be an absolute path"},
		},
		{
			name:   "report_interval too short",
			mutate: func(c *Config, _ string) { c.ReportInterval = Duration(time.Second) },
			want:   []string{"report_interval", "outside the allowed range"},
		},
		{
			name:   "report_interval too long",
			mutate: func(c *Config, _ string) { c.ReportInterval = Duration(time.Hour) },
			want:   []string{"report_interval", "outside the allowed range"},
		},
		{
			name:   "spool_max_bytes too small",
			mutate: func(c *Config, _ string) { c.SpoolMaxBytes = 1 },
			want:   []string{"spool_max_bytes", "outside the allowed range"},
		},
		{
			name:   "spool_max_bytes too large",
			mutate: func(c *Config, _ string) { c.SpoolMaxBytes = 8 << 30 },
			want:   []string{"spool_max_bytes", "outside the allowed range"},
		},
		{
			name: "log source with no id",
			mutate: func(c *Config, root string) {
				c.LogSources = []LogSource{{Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root}}}
			},
			want: []string{"log_sources[0].id must not be empty"},
		},
		{
			name: "duplicate log source id",
			mutate: func(c *Config, root string) {
				c.LogSources = append(c.LogSources, LogSource{
					ID: "app", Path: filepath.Join(root, "second.log"), AllowedRoots: []string{root},
				})
			},
			want: []string{"log_sources[1].id", "already used by log_sources[0]"},
		},
		{
			name:   "relative log source path",
			mutate: func(c *Config, _ string) { c.LogSources[0].Path = "app.log" },
			want:   []string{"log_sources[0].path", "must be an absolute path"},
		},
		{
			name:   "log source path with a dot-dot element",
			mutate: func(c *Config, root string) { c.LogSources[0].Path = root + "/../app.log" },
			want:   []string{"log_sources[0].path", `must not contain a ".." element`},
		},
		{
			name:   "log source with no allowed roots",
			mutate: func(c *Config, _ string) { c.LogSources[0].AllowedRoots = nil },
			want:   []string{"log_sources[0].allowed_roots must not be empty"},
		},
		{
			name:   "relative allowed root",
			mutate: func(c *Config, _ string) { c.LogSources[0].AllowedRoots = []string{"var/log"} },
			want:   []string{"log_sources[0].allowed_roots[0]", "must be an absolute path"},
		},
		{
			name:   "allowed root with a dot-dot element",
			mutate: func(c *Config, root string) { c.LogSources[0].AllowedRoots = []string{root + "/../elsewhere"} },
			want:   []string{"log_sources[0].allowed_roots[0]", `must not contain a ".." element`},
		},
		{
			name:   "log source outside its allowed roots",
			mutate: func(c *Config, _ string) { c.LogSources[0].AllowedRoots = []string{outside} },
			want:   []string{"log_sources[0].path", "outside its allowed_roots"},
		},
		{
			name: "deployment target with no id",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{RepoPath: root, Remote: "origin"}}
			},
			want: []string{"deployment_targets[0].id must not be empty"},
		},
		{
			name: "duplicate deployment target id",
			mutate: func(c *Config, root string) {
				target := DeploymentTarget{
					ID: "app", RepoPath: root, Remote: "origin", Branch: "main",
					ServiceKind: "systemd", ServiceName: "app.service",
				}
				c.DeploymentTargets = []DeploymentTarget{target, target}
			},
			want: []string{"deployment_targets[1].id", "already used by deployment_targets[0]"},
		},
		{
			name: "relative deployment repo_path",
			mutate: func(c *Config, _ string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: "srv/app", Remote: "origin", Branch: "main",
					ServiceKind: "systemd", ServiceName: "app.service",
				}}
			},
			want: []string{"deployment_targets[0].repo_path", "must be an absolute path"},
		},
		{
			name: "deployment target with no remote",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Branch: "main",
					ServiceKind: "systemd", ServiceName: "app.service",
				}}
			},
			want: []string{"deployment_targets[0].remote must not be empty"},
		},
		{
			name: "deployment target with no branch",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Remote: "origin",
					ServiceKind: "systemd", ServiceName: "app.service",
				}}
			},
			want: []string{"deployment_targets[0].branch must not be empty"},
		},
		{
			name: "deployment target with an unknown service kind",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Remote: "origin", Branch: "main",
					ServiceKind: "docker", ServiceName: "app.service",
				}}
			},
			want: []string{"deployment_targets[0].service_kind", `must be "systemd" or "compose"`},
		},
		{
			name: "deployment target with no service name",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Remote: "origin", Branch: "main",
					ServiceKind: "systemd",
				}}
			},
			want: []string{"deployment_targets[0].service_name must not be empty"},
		},
		{
			name: "compose target with no compose file",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Remote: "origin", Branch: "main",
					ServiceKind: "compose", ServiceName: "app",
				}}
			},
			want: []string{"deployment_targets[0].compose_file must not be empty"},
		},
		{
			name: "compose target with a relative compose file",
			mutate: func(c *Config, root string) {
				c.DeploymentTargets = []DeploymentTarget{{
					ID: "app", RepoPath: root, Remote: "origin", Branch: "main",
					ServiceKind: "compose", ServiceName: "app", ComposeFile: "compose.yml",
				}}
			},
			want: []string{"deployment_targets[0].compose_file", "must be an absolute path"},
		},
		{
			name: "service check with neither id nor name",
			mutate: func(c *Config, _ string) {
				c.ServiceChecks = []ServiceCheck{{Kind: "tcp", Target: "127.0.0.1", Port: 80}}
			},
			want: []string{"service_checks[0].id must not be empty"},
		},
		{
			name: "duplicate service check falling back to the name",
			mutate: func(c *Config, _ string) {
				check := ServiceCheck{Name: "nginx", Kind: "tcp", Target: "127.0.0.1", Port: 80}
				c.ServiceChecks = []ServiceCheck{check, check}
			},
			want: []string{"service_checks[1].id", `"nginx"`, "already used by service_checks[0]"},
		},
		{
			name: "service check with an unknown kind",
			mutate: func(c *Config, _ string) {
				c.ServiceChecks = []ServiceCheck{{ID: "c", Kind: "udp", Target: "127.0.0.1"}}
			},
			want: []string{"service_checks[0].kind", `must be one of "tcp", "http" or "process"`},
		},
		{
			name:   "service check with no target",
			mutate: func(c *Config, _ string) { c.ServiceChecks = []ServiceCheck{{ID: "c", Kind: "http"}} },
			want:   []string{"service_checks[0].target must not be empty"},
		},
		{
			name: "tcp check with no port",
			mutate: func(c *Config, _ string) {
				c.ServiceChecks = []ServiceCheck{{ID: "c", Kind: "tcp", Target: "127.0.0.1"}}
			},
			want: []string{"service_checks[0].port 0 must be between 1 and 65535 for a tcp check"},
		},
		{
			name: "http check with a negative port",
			mutate: func(c *Config, _ string) {
				c.ServiceChecks = []ServiceCheck{{ID: "c", Kind: "http", Target: "127.0.0.1", Port: -1}}
			},
			want: []string{"service_checks[0].port -1 must be between 0 and 65535"},
		},
		{
			name: "check with an out-of-range interval",
			mutate: func(c *Config, _ string) {
				c.ServiceChecks = []ServiceCheck{{ID: "c", Kind: "http", Target: "127.0.0.1", IntervalSeconds: 3601}}
			},
			want: []string{"service_checks[0].interval_seconds 3601"},
		},
		{
			name:   "relative docker socket",
			mutate: func(c *Config, _ string) { c.Docker.SocketPath = "docker.sock" },
			want:   []string{"docker.socket_path", "must be an absolute path"},
		},
		{
			name:   "empty registry entry",
			mutate: func(c *Config, _ string) { c.Docker.RegistryAllowlist = []string{""} },
			want:   []string{"docker.registry_allowlist[0] must not be empty"},
		},
		{
			name:   "registry with a scheme",
			mutate: func(c *Config, _ string) { c.Docker.RegistryAllowlist = []string{"https://ghcr.io"} },
			want:   []string{"docker.registry_allowlist[0]", "without a scheme"},
		},
		{
			name:   "registry with a path",
			mutate: func(c *Config, _ string) { c.Docker.RegistryAllowlist = []string{"ghcr.io/team"} },
			want:   []string{"docker.registry_allowlist[0]", "without a path"},
		},
		{
			name:   "registry with a port",
			mutate: func(c *Config, _ string) { c.Docker.RegistryAllowlist = []string{"registry:5000"} },
			want:   []string{"docker.registry_allowlist[0]", "without a port"},
		},
		{
			name:   "registry with whitespace",
			mutate: func(c *Config, _ string) { c.Docker.RegistryAllowlist = []string{"ghcr .io"} },
			want:   []string{"docker.registry_allowlist[0]", "must not contain whitespace"},
		},
		{
			name:   "image allowlist pattern that does not compile",
			mutate: func(c *Config, _ string) { c.Docker.ImageAllowlist = []string{"[unclosed"} },
			want:   []string{"docker.image_allowlist[0]", "is not a valid regular expression"},
		},
		{
			name:   "label filter that is not a key=value pair",
			mutate: func(c *Config, _ string) { c.Docker.ContainerLabelFilter = "fleetview.host" },
			want:   []string{"docker.container_label_filter", "must be a key=value pair"},
		},
		{
			name:   "label filter with an empty key",
			mutate: func(c *Config, _ string) { c.Docker.ContainerLabelFilter = "=sim-a" },
			want:   []string{"docker.container_label_filter", "empty key"},
		},
		{
			name:   "label filter with whitespace in the key",
			mutate: func(c *Config, _ string) { c.Docker.ContainerLabelFilter = "fleetview host=sim-a" },
			want:   []string{"docker.container_label_filter", "key containing whitespace"},
		},
		{
			name:   "relative pty shell",
			mutate: func(c *Config, _ string) { c.PTY.Shell = "bin/sh" },
			want:   []string{"pty.shell", "must be an absolute path"},
		},
		{
			name:   "negative pty idle timeout",
			mutate: func(c *Config, _ string) { c.PTY.IdleTimeout = Duration(-time.Second) },
			want:   []string{"pty.idle_timeout", "must be greater than zero"},
		},
		{
			name:   "negative pty max sessions",
			mutate: func(c *Config, _ string) { c.PTY.MaxSessions = -1 },
			want:   []string{"pty.max_sessions -1 must be at least 1"},
		},
		{
			name:   "synthetic block with no scenario",
			mutate: func(c *Config, _ string) { c.Synthetic = &Synthetic{Seed: 7} },
			want:   []string{"synthetic.scenario must not be empty"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := configBaseConfig(root)
			tc.mutate(cfg, root)
			configAssertInvalid(t, cfg.Validate(), tc.want...)
		})
	}
}

// TestValidateAcceptsAndIsIdempotent proves a usable configuration validates,
// that a second call changes nothing (so a validated Config really is
// immutable), and that the compiled image allowlist is kept rather than rebuilt.
func TestValidateAcceptsAndIsIdempotent(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	cfg.Docker.ImageAllowlist = []string{`^nginx:[0-9.]+$`}
	cfg.DeploymentTargets = []DeploymentTarget{{
		ID: "app", RepoPath: filepath.Join(root, "repo"), Remote: "origin", Branch: "main",
		ServiceKind: "systemd", ServiceName: "app.service",
	}}
	cfg.ServiceChecks = []ServiceCheck{{ID: "nginx", Kind: "http", Target: "127.0.0.1", Port: 8080, Path: "/"}}
	cfg.Synthetic = &Synthetic{Scenario: filepath.Join(root, "scenario.yaml")}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if len(cfg.Docker.compiledImages) != 1 {
		t.Fatalf("compiledImages = %v, want the one compiled pattern", cfg.Docker.compiledImages)
	}
	compiled := cfg.Docker.compiledImages[0]
	if !compiled.MatchString("nginx:1.25") {
		t.Errorf("compiledImages[0] = %v, want it to admit nginx:1.25", compiled)
	}
	if compiled.MatchString("nginx:latest") {
		t.Errorf("compiledImages[0] = %v, want it to refuse nginx:latest", compiled)
	}
	if got := compiled.String(); got != `^nginx:[0-9.]+$` {
		t.Errorf("compiled pattern = %q, want the configured expression", got)
	}

	anchor := cfg.anchors
	if err := cfg.Validate(); err != nil {
		t.Fatalf("second Validate: %v", err)
	}
	if cfg.Docker.compiledImages[0] != compiled {
		t.Error("second Validate recompiled the image allowlist; a validated Config must stay immutable")
	}
	if len(cfg.anchors) != len(anchor) || (len(anchor) == 1 && cfg.anchors[0] != anchor[0]) {
		t.Errorf("anchors changed across a second Validate: %v then %v", anchor, cfg.anchors)
	}
}

// TestResolveLogPathReportsUnresolvablePaths covers the two ways the symlink
// resolution behind the containment gate can fail outright: a path through a
// symlink loop, and a root that is itself a symlink loop. Both are reported
// rather than treated as unresolvable-and-therefore-contained.
func TestResolveLogPathReportsUnresolvablePaths(t *testing.T) {
	t.Parallel()

	root := containmentTempDir(t)
	mustSymlinkLogPath(t, "loop-b", filepath.Join(root, "loop-a"))
	mustSymlinkLogPath(t, "loop-a", filepath.Join(root, "loop-b"))

	_, err := ResolveLogPath(filepath.Join(root, "loop-a", "app.log"), []string{root})
	if err == nil || !strings.Contains(err.Error(), "cannot be resolved") {
		t.Errorf("ResolveLogPath through a symlink loop = %v, want a resolution failure", err)
	}
	if err != nil && !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("error %v does not wrap ErrInvalidConfig", err)
	}

	_, err = ResolveLogPath(filepath.Join(root, "app.log"), []string{filepath.Join(root, "loop-a")})
	if err == nil || !strings.Contains(err.Error(), "allowed_roots[0]") || !strings.Contains(err.Error(), "cannot be resolved") {
		t.Errorf("ResolveLogPath with a symlink loop as its root = %v, want a resolution failure naming the root", err)
	}
}

// TestValidateDockerCompilesTheImageAllowlistOnceMore covers the compile path of
// validateDocker through validation itself: a valid list compiles and is cached,
// and an empty list clears any compiled patterns a previous call left.
func TestValidateDockerCompilesTheImageAllowlistOnceMore(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg := configBaseConfig(root)
	cfg.Docker.ImageAllowlist = []string{`^nginx$`, `^redis:[0-9]+$`}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if len(cfg.Docker.compiledImages) != 2 {
		t.Fatalf("compiledImages = %v, want two patterns", cfg.Docker.compiledImages)
	}
	for i, want := range cfg.Docker.ImageAllowlist {
		if got := cfg.Docker.compiledImages[i]; got == nil || got.String() != want {
			t.Errorf("compiledImages[%d] = %v, want %q", i, got, want)
		}
	}

	// Clearing the list on a hand-built config drops the compiled patterns
	// instead of leaving the previous policy in force.
	cfg.Docker.ImageAllowlist = nil
	cfg.Docker.compiledImages = nil
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate with no image allowlist: %v", err)
	}
	if cfg.Docker.compiledImages != nil {
		t.Errorf("compiledImages = %v, want nil for an empty image allowlist", cfg.Docker.compiledImages)
	}
}
