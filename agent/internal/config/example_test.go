package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

// example_test.go pins deploy/agent/agent.yaml.example to the decoder in this
// package. Load uses KnownFields(true) and refuses a written zero, so an example
// that drifts from Config is a startup failure for every operator who copies it;
// these tests are what makes that drift visible before an operator finds it.

// exampleConfigPath is the shipped example, resolved from this package's
// directory (agent/internal/config).
const exampleConfigPath = "../../../deploy/agent/agent.yaml.example"

// exampleConfigText reads the shipped example.
func exampleConfigText(t *testing.T) string {
	t.Helper()
	text, err := os.ReadFile(exampleConfigPath)
	if err != nil {
		t.Fatalf("read %s: %v", exampleConfigPath, err)
	}
	return string(text)
}

// TestExampleConfigLoadsWithItsDocumentedDefaults loads the shipped example
// through the real startup path - strict decode plus Validate - and asserts the
// values it documents, which are the agent's own defaults.
func TestExampleConfigLoadsWithItsDocumentedDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := Load(exampleConfigPath)
	if err != nil {
		t.Fatalf("Load(%s): %v", exampleConfigPath, err)
	}

	// The example documents the agent's own defaults, so the two must agree:
	// a default that changed in config.go without the example following it is
	// an operator reading a number the agent no longer uses.
	if DefaultReportInterval != 30*time.Second ||
		DefaultSpoolMaxBytes != 67108864 ||
		DefaultPTYIdleTimeout != 15*time.Minute ||
		DefaultPTYMaxSessions != 2 ||
		DefaultDockerSocketPath != "/var/run/docker.sock" ||
		DefaultRegistry != "docker.io" {
		t.Fatal("a package default no longer matches the value deploy/agent/agent.yaml.example documents")
	}

	if cfg.BackendURL != "https://fleetview.example.com" {
		t.Errorf("BackendURL = %q, want the documented placeholder", cfg.BackendURL)
	}
	if cfg.HostID != "01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Errorf("HostID = %q, want the documented placeholder ULID", cfg.HostID)
	}
	if cfg.TokenFile != DefaultTokenFile {
		t.Errorf("TokenFile = %q, want the default %q", cfg.TokenFile, DefaultTokenFile)
	}
	if got := cfg.ReportInterval.Duration(); got != DefaultReportInterval {
		t.Errorf("ReportInterval = %s, want the documented 30s default", got)
	}
	if cfg.StateDir != DefaultStateDir {
		t.Errorf("StateDir = %q, want the default %q", cfg.StateDir, DefaultStateDir)
	}
	if cfg.SpoolMaxBytes != 67108864 {
		t.Errorf("SpoolMaxBytes = %d, want the documented 67108864", cfg.SpoolMaxBytes)
	}
	if cfg.SpoolMaxBytes != DefaultSpoolMaxBytes {
		t.Errorf("SpoolMaxBytes = %d, want the default %d", cfg.SpoolMaxBytes, DefaultSpoolMaxBytes)
	}

	if len(cfg.LogSources) != 1 {
		t.Fatalf("LogSources = %+v, want the one documented source", cfg.LogSources)
	}
	src := cfg.LogSources[0]
	if src.ID != "1" || src.Path != "/var/log/fleetview/app.log" || len(src.AllowedRoots) != 1 || src.AllowedRoots[0] != "/var/log" {
		t.Errorf("LogSources[0] = %+v, want id 1 under /var/log/fleetview/app.log allowed by /var/log", src)
	}

	if len(cfg.DeploymentTargets) != 1 {
		t.Fatalf("DeploymentTargets = %+v, want the one documented target", cfg.DeploymentTargets)
	}
	target := cfg.DeploymentTargets[0]
	if target.ID != "web-app" || target.RepoPath != "/srv/app" || target.Remote != "origin" || target.Branch != "main" {
		t.Errorf("DeploymentTargets[0] = %+v, want the documented web-app target", target)
	}
	if target.ServiceKind != "systemd" || target.ServiceName != "web-app.service" || target.ComposeFile != "" {
		t.Errorf("DeploymentTargets[0] = %+v, want the documented systemd unit and no compose file", target)
	}

	if len(cfg.ServiceChecks) != 1 {
		t.Fatalf("ServiceChecks = %+v, want the one documented check", cfg.ServiceChecks)
	}
	check := cfg.ServiceChecks[0]
	if check.ID != "nginx-tcp" || check.Kind != "tcp" || check.Target != "127.0.0.1" || check.Port != 8080 || check.IntervalSeconds != 30 {
		t.Errorf("ServiceChecks[0] = %+v, want the documented tcp check on 127.0.0.1:8080", check)
	}

	if cfg.PTY.Shell != "/bin/bash" {
		t.Errorf("PTY.Shell = %q, want the documented /bin/bash", cfg.PTY.Shell)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != DefaultPTYIdleTimeout {
		t.Errorf("PTY.IdleTimeout = %s, want the documented 15m default", got)
	}
	if cfg.PTY.MaxSessions != DefaultPTYMaxSessions {
		t.Errorf("PTY.MaxSessions = %d, want the documented 2 default", cfg.PTY.MaxSessions)
	}

	if cfg.Docker.SocketPath != DefaultDockerSocketPath {
		t.Errorf("Docker.SocketPath = %q, want the default %q", cfg.Docker.SocketPath, DefaultDockerSocketPath)
	}
	if len(cfg.Docker.RegistryAllowlist) != 1 || cfg.Docker.RegistryAllowlist[0] != DefaultRegistry {
		t.Errorf("Docker.RegistryAllowlist = %v, want [%s]", cfg.Docker.RegistryAllowlist, DefaultRegistry)
	}
	if len(cfg.Docker.ImageAllowlist) != 0 {
		t.Errorf("Docker.ImageAllowlist = %v, want the documented empty default", cfg.Docker.ImageAllowlist)
	}
	if cfg.Docker.ContainerLabelFilter != "" {
		t.Errorf("Docker.ContainerLabelFilter = %q, want the documented empty default", cfg.Docker.ContainerLabelFilter)
	}

	// The synthetic block is acceptance-only, so an operator's example must not
	// enable it: the shipped file keeps it commented out.
	if cfg.Synthetic != nil {
		t.Errorf("Synthetic = %+v, want nil so the example does not play a scenario on a real host", cfg.Synthetic)
	}
}

// TestExampleConfigRefusesAWrittenZero asserts the rule that shapes the example
// and install.sh's rendered file alike: the agent rejects an explicitly written
// zero for report_interval, pty.idle_timeout and pty.max_sessions, and takes the
// documented default only when the key is absent.
func TestExampleConfigRefusesAWrittenZero(t *testing.T) {
	t.Parallel()

	text := exampleConfigText(t)
	cases := []struct {
		name    string
		from    string
		to      string
		wantMsg string
	}{
		{
			name:    "report_interval zero",
			from:    "report_interval: 30s",
			to:      "report_interval: 0s",
			wantMsg: "report_interval",
		},
		{
			name:    "pty idle_timeout zero",
			from:    "idle_timeout: 15m",
			to:      "idle_timeout: 0s",
			wantMsg: "pty.idle_timeout",
		},
		{
			name:    "pty max_sessions zero",
			from:    "max_sessions: 2",
			to:      "max_sessions: 0",
			wantMsg: "pty.max_sessions",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mutated := strings.Replace(text, tc.from, tc.to, 1)
			if mutated == text {
				t.Fatalf("the example no longer holds %q, so this case tests nothing", tc.from)
			}
			path := configWriteYAML(t, mutated)
			cfg, err := Load(path)
			if cfg != nil {
				t.Fatalf("Load() = %+v, want no configuration for a written zero", cfg)
			}
			configAssertInvalid(t, err, tc.wantMsg)
		})
	}
}

// TestExampleConfigDocumentsEveryDeclaredKey asserts the promise config.go's
// package doc makes: every key the decoder accepts is documented in the example.
// A key added to Config without a line in the example is a setting an operator
// cannot discover, so this test names it.
func TestExampleConfigDocumentsEveryDeclaredKey(t *testing.T) {
	t.Parallel()

	text := exampleConfigText(t)
	keys := []string{
		// Top level.
		"backend_url", "host_id", "token_file", "report_interval", "state_dir",
		"spool_max_bytes", "log_sources", "deployment_targets", "service_checks",
		"pty", "docker", "synthetic",
		// log_sources[]
		"id", "path", "allowed_roots",
		// deployment_targets[]
		"repo_path", "remote", "branch", "service_kind", "service_name", "compose_file",
		// service_checks[]
		"name", "kind", "target", "port", "interval_seconds",
		// pty
		"shell", "idle_timeout", "max_sessions",
		// docker
		"socket_path", "registry_allowlist", "image_allowlist", "container_label_filter",
		// synthetic
		"scenario", "seed",
	}
	for _, key := range keys {
		if !exampleDeclaresKey(text, key) {
			t.Errorf("the example documents no %q key", key)
		}
	}
}

// exampleDeclaresKey reports whether text carries a line that writes key, either
// as a live key or as a commented-out one, which is how the example keeps the
// acceptance-only synthetic block while leaving it disabled.
func exampleDeclaresKey(text, key string) bool {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		line = strings.TrimSpace(strings.TrimPrefix(line, "#"))
		if strings.HasPrefix(line, key+":") {
			return true
		}
	}
	return false
}
