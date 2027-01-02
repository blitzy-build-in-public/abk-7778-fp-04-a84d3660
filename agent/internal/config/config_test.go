// config_test.go is the suite for the agent's only configuration source. It
// pins the contract the rest of the agent relies on: defaults are applied per
// field and asserted individually, a configuration that fails validation is
// never returned as usable, a key written as zero is refused where an absent key
// is defaulted, a pushed log source can only live inside a locally granted root,
// the receiver of ApplyManaged and ApplySync never changes, the effective file
// is mode 0600 and atomic, and a corrupt effective file never prevents startup.
//
// Every fixture lives in t.TempDir(): there is no testdata directory and no test
// reads the repository except the advisory example-parity check, which skips when
// deploy/agent/agent.yaml.example is absent. Nothing here touches the network,
// the Docker daemon, /etc/fleetview, /var/lib/fleetview or the wall clock, and
// no test depends on the order another test runs in.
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

	"gopkg.in/yaml.v3"
)

// validConfigYAML is the smallest document that loads: the two required keys and
// nothing else, so every other field is taken from the package's defaults.
const validConfigYAML = `backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
`

// allKeysYAML mirrors deploy/agent/agent.yaml.example: it names every key this
// agent version declares, with values that validate. The two files must be kept
// in lockstep, because the decoder rejects unknown keys — a key present here and
// missing there is an undocumented setting, and a key present there and missing
// here is a startup failure for the operator who copies the example.
const allKeysYAML = `backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
token_file: /etc/fleetview/agent.token
report_interval: 30s
state_dir: /var/lib/fleetview
spool_max_bytes: 67108864
log_sources:
  - id: app
    path: /var/log/fleetview/app.log
    allowed_roots: [/var/log/fleetview]
deployment_targets:
  - id: api
    repo_path: /srv/app
    remote: origin
    branch: main
    service_kind: compose
    service_name: api
    compose_file: /srv/app/docker-compose.yml
service_checks:
  - id: redis-tcp
    name: redis tcp
    kind: tcp
    target: 127.0.0.1
    port: 6379
    path: /
    interval_seconds: 30
pty:
  shell: /bin/sh
  idle_timeout: 15m
  max_sessions: 2
docker:
  socket_path: /var/run/docker.sock
  registry_allowlist: [docker.io, ghcr.io]
  image_allowlist: ["^nginx:[0-9.]+$"]
  container_label_filter: fleetview.host=sim-host-a
synthetic:
  scenario: fixtures/scenarios/steady.yaml
  seed: 7
`

// writeConfig writes body to agent.yaml inside t.TempDir and returns its path,
// so a Load case names only the document it is testing.
func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "agent.yaml")
	configWriteFile(t, path, body)
	return path
}

// validSource is a log source that validates as it stands under root, so a
// table case can change the one field it is about.
func validSource(root string) LogSource {
	return LogSource{ID: "app", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root}}
}

// validTarget is a deployment target that validates as it stands under root.
func validTarget(root string) DeploymentTarget {
	return DeploymentTarget{
		ID:          "api",
		RepoPath:    filepath.Join(root, "app"),
		Remote:      "origin",
		Branch:      "main",
		ServiceKind: "compose",
		ServiceName: "api",
		ComposeFile: filepath.Join(root, "app", "docker-compose.yml"),
	}
}

// validCheck is a service check that validates as it stands.
func validCheck() ServiceCheck {
	return ServiceCheck{ID: "redis-tcp", Kind: "tcp", Target: "127.0.0.1", Port: 6379}
}

// copyStrings copies a string slice, keeping nil distinct from empty so a
// snapshot can be compared with reflect.DeepEqual.
func copyStrings(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// snapshotConfig returns a deep copy of everything a configuration holds, so an
// immutability assertion cannot be fooled by a change that reached the receiver
// through a shared slice header.
func snapshotConfig(c *Config) Config {
	out := *c
	out.anchors = copyStrings(c.anchors)
	out.LogSources = make([]LogSource, len(c.LogSources))
	for i, s := range c.LogSources {
		out.LogSources[i] = s
		out.LogSources[i].AllowedRoots = copyStrings(s.AllowedRoots)
	}
	out.DeploymentTargets = append([]DeploymentTarget(nil), c.DeploymentTargets...)
	out.ServiceChecks = append([]ServiceCheck(nil), c.ServiceChecks...)
	out.Docker = c.Docker
	out.Docker.RegistryAllowlist = copyStrings(c.Docker.RegistryAllowlist)
	out.Docker.ImageAllowlist = copyStrings(c.Docker.ImageAllowlist)
	if c.Docker.compiledImages != nil {
		out.Docker.compiledImages = append([]*regexp.Regexp(nil), c.Docker.compiledImages...)
	}
	return out
}

// ---------------------------------------------------------------------------
// Defaults
// ---------------------------------------------------------------------------

// assertDefaults checks every default the package promises for a configuration
// that leaves its optional keys out. Each expected value is a literal rather
// than the package's own constant, so the suite is an independent statement of
// the default: removing one assignment from applyDefaults must fail it.
func assertDefaults(t *testing.T, cfg *Config) {
	t.Helper()

	cases := []struct {
		name string
		got  any
		want any
	}{
		{"TokenFile", cfg.TokenFile, "/etc/fleetview/agent.token"},
		{"StateDir", cfg.StateDir, "/var/lib/fleetview"},
		{"ReportInterval", cfg.ReportInterval.Duration(), 30 * time.Second},
		{"SpoolMaxBytes", cfg.SpoolMaxBytes, int64(67108864)},
		{"Docker.SocketPath", cfg.Docker.SocketPath, "/var/run/docker.sock"},
		{"Docker.RegistryAllowlist", cfg.Docker.RegistryAllowlist, []string{"docker.io"}},
		{"Docker.ImageAllowlist length", len(cfg.Docker.ImageAllowlist), 0},
		{"Docker.ContainerLabelFilter", cfg.Docker.ContainerLabelFilter, ""},
		{"PTY.Shell", cfg.PTY.Shell, "/bin/sh"},
		{"PTY.IdleTimeout", cfg.PTY.IdleTimeout.Duration(), 15 * time.Minute},
		{"PTY.MaxSessions", cfg.PTY.MaxSessions, 2},
	}
	for _, tc := range cases {
		if !reflect.DeepEqual(tc.got, tc.want) {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
}

// TestLoadAppliesDefaultsFromMinimalFile pins every default the package applies
// to a file that sets only the two required keys.
func TestLoadAppliesDefaultsFromMinimalFile(t *testing.T) {
	t.Parallel()

	cfg, err := Load(writeConfig(t, validConfigYAML))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg == nil {
		t.Fatal("Load returned no configuration and no error")
	}
	assertDefaults(t, cfg)
}

// TestValidateAppliesDefaultsToZeroValue covers the second door into the
// package: a struct built in code cannot smuggle a zero interval, a zero spool
// cap or a zero session cap past Validate.
func TestValidateAppliesDefaultsToZeroValue(t *testing.T) {
	t.Parallel()

	cfg := &Config{BackendURL: "http://localhost:8000", HostID: "01JQ8Z6T9K4M2X5V7B1C3D5E7F"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	assertDefaults(t, cfg)
}

// TestDefaultsApplyPerFieldNotPerBlock proves a block that sets one key still
// takes the defaults for the keys it leaves out, and keeps the key it set.
func TestDefaultsApplyPerFieldNotPerBlock(t *testing.T) {
	t.Parallel()

	cfg, err := Load(writeConfig(t, `backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
docker:
  container_label_filter: fleetview.host=a
pty:
  max_sessions: 1
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Docker.ContainerLabelFilter != "fleetview.host=a" {
		t.Errorf("Docker.ContainerLabelFilter = %q, want the value the file set", cfg.Docker.ContainerLabelFilter)
	}
	if cfg.Docker.SocketPath != DefaultDockerSocketPath {
		t.Errorf("Docker.SocketPath = %q, want the default %q", cfg.Docker.SocketPath, DefaultDockerSocketPath)
	}
	if !reflect.DeepEqual(cfg.Docker.RegistryAllowlist, []string{DefaultRegistry}) {
		t.Errorf("Docker.RegistryAllowlist = %v, want the default [%s]", cfg.Docker.RegistryAllowlist, DefaultRegistry)
	}
	if cfg.PTY.MaxSessions != 1 {
		t.Errorf("PTY.MaxSessions = %d, want the value the file set", cfg.PTY.MaxSessions)
	}
	if cfg.PTY.Shell != DefaultPTYShell {
		t.Errorf("PTY.Shell = %q, want the default %q", cfg.PTY.Shell, DefaultPTYShell)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != DefaultPTYIdleTimeout {
		t.Errorf("PTY.IdleTimeout = %s, want the default %s", got, DefaultPTYIdleTimeout)
	}
}

// TestValidateIsIdempotent proves a second Validate changes nothing, including
// the compiled image allowlist: the agent keeps the configuration it validated
// while ApplySync hands it a new one, so a re-validation must not rewrite the
// value the docker consumer holds.
func TestValidateIsIdempotent(t *testing.T) {
	t.Parallel()

	cfg := configBaseConfig(t.TempDir())
	cfg.Docker.ImageAllowlist = []string{`^nginx:[0-9.]+$`}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("first Validate: %v", err)
	}
	compiled := cfg.Docker.compiledImages

	before := snapshotConfig(cfg)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("second Validate: %v", err)
	}
	after := snapshotConfig(cfg)
	if !reflect.DeepEqual(before, after) {
		t.Errorf("the second Validate changed the configuration:\nbefore: %+v\nafter:  %+v", before, after)
	}
	if len(cfg.Docker.compiledImages) != len(compiled) {
		t.Fatalf("compiledImages holds %d expressions, want %d", len(cfg.Docker.compiledImages), len(compiled))
	}
	for i, re := range cfg.Docker.compiledImages {
		if re != compiled[i] {
			t.Errorf("compiledImages[%d] was recompiled by the second Validate", i)
		}
	}
}

// ---------------------------------------------------------------------------
// Load: document shape and decode errors
// ---------------------------------------------------------------------------

// TestLoadRejectsUnknownKey proves the decoder is strict: a key this version
// does not declare stops startup instead of being ignored, which is what keeps
// deploy/agent/agent.yaml.example and the struct tags in step.
func TestLoadRejectsUnknownKey(t *testing.T) {
	t.Parallel()

	path := writeConfig(t, validConfigYAML+"bogus_key: 1\n")
	cfg, err := Load(path)
	if err == nil {
		t.Fatalf("Load = %+v, want a rejection of the unknown key", cfg)
	}
	if cfg != nil {
		t.Errorf("Load returned %+v beside its error, want no configuration", cfg)
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("error %v does not wrap ErrInvalidConfig", err)
	}
	if !strings.Contains(err.Error(), "load agent config "+path+":") {
		t.Errorf("error %q does not carry the load wrapper for %s", err, path)
	}
	if !strings.Contains(err.Error(), "bogus_key") {
		t.Errorf("error %q does not name the unknown key", err)
	}
}

// TestLoadRejectsTrailingDocument covers the second document yaml.v3 would
// otherwise ignore silently, leaving half the file unread and unvalidated.
func TestLoadRejectsTrailingDocument(t *testing.T) {
	t.Parallel()

	t.Run("one document loads", func(t *testing.T) {
		t.Parallel()

		if _, err := Load(writeConfig(t, validConfigYAML)); err != nil {
			t.Fatalf("Load of a one-document file: %v", err)
		}
	})

	t.Run("second document is refused", func(t *testing.T) {
		t.Parallel()

		path := writeConfig(t, validConfigYAML+"---\nbackend_url: https://other.example\nhost_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7G\n")
		cfg, err := Load(path)
		if err == nil {
			t.Fatalf("Load = %+v, want a rejection of the trailing document", cfg)
		}
		if cfg != nil {
			t.Errorf("Load returned %+v beside its error, want no configuration", cfg)
		}
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("error %v does not wrap ErrInvalidConfig", err)
		}
		if !strings.Contains(err.Error(), "trailing") || !strings.Contains(err.Error(), "second") {
			t.Errorf("error %q does not say the second document is unsupported", err)
		}
	})
}

// TestLoadRejectsEmptyFile covers a file with no document at all: it is a
// configuration error, not a panic and not a usable zero-valued configuration.
func TestLoadRejectsEmptyFile(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		body string
	}{
		{"zero bytes", ""},
		{"whitespace only", "   \n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatalf("Load = %+v, want a rejection", cfg)
			}
			if cfg != nil {
				t.Errorf("Load returned %+v beside its error, want no configuration", cfg)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("error %v does not wrap ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), "file is empty") {
				t.Errorf("error %q does not say the file is empty", err)
			}
		})
	}
}

// TestLoadMissingFile pins the wrapper a startup error carries so an operator
// can see which path was read: a path that cannot be opened is a filesystem
// failure, not a validation rejection.
func TestLoadMissingFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "absent.yaml")
	cfg, err := Load(path)
	if err == nil {
		t.Fatalf("Load(%s) = %+v, want an error", path, cfg)
	}
	if cfg != nil {
		t.Errorf("Load returned %+v beside its error, want no configuration", cfg)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error %v does not wrap fs.ErrNotExist", err)
	}
	if !strings.Contains(err.Error(), "load agent config "+path+":") {
		t.Errorf("error %q does not carry the load wrapper and path %s", err, path)
	}
	if errors.Is(err, ErrInvalidConfig) {
		t.Errorf("error %v reports a validation failure; a missing file is not one", err)
	}
}

// TestLoadRejectsBareIntegerDuration pins the reason Duration exists: a plain
// integer must not be read as a nanosecond count, and the rejection must name
// the field it came from.
func TestLoadRejectsBareIntegerDuration(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		body     string
		field    string
		wantText string
	}{
		{
			name:     "report_interval",
			body:     validConfigYAML + "report_interval: 30\n",
			field:    "report_interval",
			wantText: `got !!int "30"`,
		},
		{
			name:     "pty idle_timeout",
			body:     validConfigYAML + "pty:\n  idle_timeout: 900\n",
			field:    "pty.idle_timeout",
			wantText: `got !!int "900"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatalf("Load = %+v, want a rejection of the bare integer", cfg)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("error %v does not wrap ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("error %q does not name %s", err, tc.field)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("error %q does not report %q", err, tc.wantText)
			}
		})
	}

	t.Run("quoted durations decode", func(t *testing.T) {
		t.Parallel()

		cfg, err := Load(writeConfig(t, validConfigYAML+"report_interval: \"30s\"\npty:\n  idle_timeout: \"15m\"\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if got := cfg.ReportInterval.Duration(); got != 30*time.Second {
			t.Errorf("ReportInterval = %s, want 30s", got)
		}
		if got := cfg.PTY.IdleTimeout.Duration(); got != 15*time.Minute {
			t.Errorf("PTY.IdleTimeout = %s, want 15m", got)
		}
	})
}

// TestLoadRejectsNonStringDuration covers the other node kinds a duration key
// can carry: each is refused with the offending value named, and none panics.
func TestLoadRejectsNonStringDuration(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		body     string
		field    string
		wantText string
	}{
		{
			name:     "boolean",
			body:     validConfigYAML + "report_interval: true\n",
			field:    "report_interval",
			wantText: `got !!bool "true"`,
		},
		{
			name:     "sequence",
			body:     validConfigYAML + "report_interval: [30s]\n",
			field:    "report_interval",
			wantText: "got !!seq",
		},
		{
			name:     "mapping",
			body:     validConfigYAML + "pty:\n  idle_timeout: {minutes: 15}\n",
			field:    "pty.idle_timeout",
			wantText: "got !!map",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatalf("Load = %+v, want a rejection", cfg)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("error %v does not wrap ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("error %q does not name %s", err, tc.field)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("error %q does not report %q", err, tc.wantText)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Validate: the rejection matrix
// ---------------------------------------------------------------------------

// TestValidateRejects walks every section of the configuration. Each case starts
// from a configuration that validates as it stands and changes one field, so
// the rejection it expects can only have come from that field — and every case
// names the offending field in the message as well as wrapping
// ErrInvalidConfig, because a rejection an operator cannot act on is a defect.
func TestValidateRejects(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	cases := []struct {
		name    string
		mutate  func(c *Config)
		want    []string
		notWant []string
	}{
		{
			name:   "backend_url empty",
			mutate: func(c *Config) { c.BackendURL = "" },
			want:   []string{"backend_url", "must not be empty"},
		},
		{
			name:   "backend_url with a scheme other than http or https",
			mutate: func(c *Config) { c.BackendURL = "ftp://backend" },
			want:   []string{"backend_url", "absolute http or https URL"},
		},
		{
			name:   "backend_url without a host",
			mutate: func(c *Config) { c.BackendURL = "/api/v1" },
			want:   []string{"backend_url", "absolute http or https URL"},
		},
		{
			// The value is a placeholder, not a credential: what matters is that
			// the rejection quotes the redacted URL, so a password an operator
			// pastes into the file never reaches a log line or an error message.
			name:    "backend_url carrying credentials",
			mutate:  func(c *Config) { c.BackendURL = "https://user:REDACTED_PASSWORD@backend" },
			want:    []string{"backend_url", "must not carry credentials", "user:xxxxx@backend"},
			notWant: []string{"REDACTED_PASSWORD"},
		},
		{
			name:   "host_id empty",
			mutate: func(c *Config) { c.HostID = "" },
			want:   []string{"host_id", "must not be empty"},
		},
		{
			name:   "host_id shorter than a ULID",
			mutate: func(c *Config) { c.HostID = "host-1" },
			want:   []string{"host_id", `"host-1"`, "26-character ULID"},
		},
		{
			name:   "host_id with a lowercase letter",
			mutate: func(c *Config) { c.HostID = "01jq8z6t9k4m2x5v7b1c3d5e7f" },
			want:   []string{"host_id", `"01jq8z6t9k4m2x5v7b1c3d5e7f"`, "26-character ULID"},
		},
		{
			name:   "host_id with a letter outside the Crockford alphabet",
			mutate: func(c *Config) { c.HostID = "01JQ8Z6T9K4M2X5V7B1C3D5E7I" },
			want:   []string{"host_id", `"01JQ8Z6T9K4M2X5V7B1C3D5E7I"`, "26-character ULID"},
		},
		{
			name:   "host_id longer than a ULID",
			mutate: func(c *Config) { c.HostID = "01JQ8Z6T9K4M2X5V7B1C3D5E7FA" },
			want:   []string{"host_id", `"01JQ8Z6T9K4M2X5V7B1C3D5E7FA"`, "26-character ULID"},
		},
		{
			// The rejection quotes the value, so a control character reaches a
			// single-line log record escaped instead of breaking the line.
			name:    "host_id carrying a control character",
			mutate:  func(c *Config) { c.HostID = "01JQ8Z6T9K4M2X5V7B1C3D5E\nF" },
			want:    []string{"host_id", "26-character ULID"},
			notWant: []string{"\n", "\r"},
		},
		{
			name:   "token_file relative",
			mutate: func(c *Config) { c.TokenFile = "agent.token" },
			want:   []string{"token_file", "absolute path"},
		},
		{
			name:   "state_dir relative",
			mutate: func(c *Config) { c.StateDir = "state" },
			want:   []string{"state_dir", "absolute path"},
		},
		{
			name:   "report_interval below the floor",
			mutate: func(c *Config) { c.ReportInterval = Duration(4 * time.Second) },
			want:   []string{"report_interval", "outside the allowed range"},
		},
		{
			name:   "report_interval above the ceiling",
			mutate: func(c *Config) { c.ReportInterval = Duration(301 * time.Second) },
			want:   []string{"report_interval", "outside the allowed range"},
		},
		{
			name:   "spool_max_bytes below the floor",
			mutate: func(c *Config) { c.SpoolMaxBytes = 1048575 },
			want:   []string{"spool_max_bytes", "1048575", "outside the allowed range"},
		},
		{
			name:   "spool_max_bytes above the ceiling",
			mutate: func(c *Config) { c.SpoolMaxBytes = 1073741825 },
			want:   []string{"spool_max_bytes", "1073741825", "outside the allowed range"},
		},
		{
			name: "log source outside its allowed roots",
			mutate: func(c *Config) {
				c.LogSources = []LogSource{{ID: "passwd", Path: "/etc/passwd", AllowedRoots: []string{"/var/log"}}}
			},
			want: []string{"log_sources[0].path", "/etc/passwd", "outside its allowed_roots"},
		},
		{
			name: "log source with a dot-dot element",
			mutate: func(c *Config) {
				c.LogSources = []LogSource{{ID: "shadow", Path: "/var/log/../etc/shadow", AllowedRoots: []string{"/var/log"}}}
			},
			want: []string{"log_sources[0].path", `must not contain a ".." element`},
		},
		{
			name: "log source beside a root that shares its prefix",
			mutate: func(c *Config) {
				c.LogSources = []LogSource{{ID: "app", Path: "/var/log/app.log", AllowedRoots: []string{"/var/logger"}}}
			},
			want: []string{"log_sources[0].path", "outside its allowed_roots"},
		},
		{
			name: "log source with a relative path",
			mutate: func(c *Config) {
				c.LogSources = []LogSource{{ID: "app", Path: "app.log", AllowedRoots: []string{"/var/log"}}}
			},
			want: []string{"log_sources[0].path", "absolute path"},
		},
		{
			name:   "log source with an empty id",
			mutate: func(c *Config) { c.LogSources[0].ID = "" },
			want:   []string{"log_sources[0].id", "must not be empty"},
		},
		{
			name:   "log source with no allowed_roots",
			mutate: func(c *Config) { c.LogSources[0].AllowedRoots = nil },
			want:   []string{"log_sources[0].allowed_roots", "must not be empty"},
		},
		{
			name:   "log source with a relative allowed root",
			mutate: func(c *Config) { c.LogSources[0].AllowedRoots = []string{"var/log"} },
			want:   []string{"log_sources[0].allowed_roots[0]", "absolute path"},
		},
		{
			name: "two log sources sharing an id",
			mutate: func(c *Config) {
				c.LogSources = []LogSource{validSource(root), validSource(root)}
			},
			want: []string{"log_sources[1].id", "already used by log_sources[0]"},
		},
		{
			name: "deployment target with an unknown service_kind",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.ServiceKind = "kubernetes"
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].service_kind", `"kubernetes"`, `"systemd"`, `"compose"`},
		},
		{
			name: "systemd deployment target without a service_name",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.ServiceKind = "systemd"
				target.ServiceName = ""
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].service_name", "must not be empty"},
		},
		{
			name: "compose deployment target without a compose_file",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.ComposeFile = ""
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].compose_file", "must not be empty for a compose target"},
		},
		{
			name: "compose deployment target with a relative compose_file",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.ComposeFile = "docker-compose.yml"
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].compose_file", "absolute path"},
		},
		{
			name: "deployment target with a relative repo_path",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.RepoPath = "app"
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].repo_path", "absolute path"},
		},
		{
			name: "deployment target without a remote",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.Remote = ""
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].remote", "must not be empty"},
		},
		{
			name: "deployment target without a branch",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.Branch = ""
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].branch", "must not be empty"},
		},
		{
			name: "deployment target with an empty id",
			mutate: func(c *Config) {
				target := validTarget(root)
				target.ID = ""
				c.DeploymentTargets = []DeploymentTarget{target}
			},
			want: []string{"deployment_targets[0].id", "must not be empty"},
		},
		{
			name: "two deployment targets sharing an id",
			mutate: func(c *Config) {
				c.DeploymentTargets = []DeploymentTarget{validTarget(root), validTarget(root)}
			},
			want: []string{"deployment_targets[1].id", "already used by deployment_targets[0]"},
		},
		{
			name: "service check with an unknown kind",
			mutate: func(c *Config) {
				check := validCheck()
				check.Kind = "udp"
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].kind", `"udp"`, `"tcp"`, `"http"`, `"process"`},
		},
		{
			name: "tcp service check without a port",
			mutate: func(c *Config) {
				check := validCheck()
				check.Port = 0
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].port", "between 1 and 65535 for a tcp check"},
		},
		{
			name: "tcp service check with a port above the range",
			mutate: func(c *Config) {
				check := validCheck()
				check.Port = 70000
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].port", "between 1 and 65535 for a tcp check"},
		},
		{
			name: "http service check with a port above the range",
			mutate: func(c *Config) {
				check := validCheck()
				check.Kind = "http"
				check.Port = 70000
				check.Path = "/healthz"
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].port", "between 0 and 65535"},
		},
		{
			name: "service check without a target",
			mutate: func(c *Config) {
				check := validCheck()
				check.Target = ""
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].target", "must not be empty"},
		},
		{
			name: "service check with an interval above the range",
			mutate: func(c *Config) {
				check := validCheck()
				check.IntervalSeconds = 7200
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].interval_seconds", "between 0 and 3600"},
		},
		{
			name: "service check with a negative interval",
			mutate: func(c *Config) {
				check := validCheck()
				check.IntervalSeconds = -1
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].interval_seconds", "between 0 and 3600"},
		},
		{
			name: "service check with no id and no name",
			mutate: func(c *Config) {
				check := validCheck()
				check.ID = ""
				check.Name = ""
				c.ServiceChecks = []ServiceCheck{check}
			},
			want: []string{"service_checks[0].id", "must not be empty"},
		},
		{
			name: "two service checks sharing an id",
			mutate: func(c *Config) {
				c.ServiceChecks = []ServiceCheck{validCheck(), validCheck()}
			},
			want: []string{"service_checks[1].id", "already used by service_checks[0]"},
		},
		{
			name:   "docker socket_path relative",
			mutate: func(c *Config) { c.Docker.SocketPath = "docker.sock" },
			want:   []string{"docker.socket_path", "absolute path"},
		},
		{
			name:   "registry allowlist entry empty",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{""} },
			want:   []string{"docker.registry_allowlist[0]", "must not be empty"},
		},
		{
			name:   "registry allowlist entry with a scheme",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"https://docker.io"} },
			want:   []string{"docker.registry_allowlist[0]", "without a scheme"},
		},
		{
			name:   "registry allowlist entry with a path",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"docker.io/library"} },
			want:   []string{"docker.registry_allowlist[0]", "without a path"},
		},
		{
			// The reference pattern admits ':' only as the tag separator, so a
			// registry carrying a port could never be named by a pull request;
			// accepting it would widen the allowlist to an entry that can never
			// match while looking like it works.
			name:   "registry allowlist entry with a port on a bare host name",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"localhost:5000"} },
			want:   []string{"docker.registry_allowlist[0]", "without a port"},
		},
		{
			name:   "registry allowlist entry with a port on a named host",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"docker.io:5000"} },
			want:   []string{"docker.registry_allowlist[0]", "without a port"},
		},
		{
			name:   "registry allowlist entry with a port at a later index",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"docker.io", "ghcr.io:443"} },
			want:   []string{"docker.registry_allowlist[1]", "without a port"},
		},
		{
			name:   "registry allowlist entry with whitespace",
			mutate: func(c *Config) { c.Docker.RegistryAllowlist = []string{"docker io"} },
			want:   []string{"docker.registry_allowlist[0]", "must not contain whitespace"},
		},
		{
			name:   "image allowlist entry that is not a regular expression",
			mutate: func(c *Config) { c.Docker.ImageAllowlist = []string{"("} },
			want:   []string{"docker.image_allowlist[0]", "not a valid regular expression"},
		},
		{
			name:   "container_label_filter without a value",
			mutate: func(c *Config) { c.Docker.ContainerLabelFilter = "novalue" },
			want:   []string{"docker.container_label_filter", "key=value"},
		},
		{
			name:   "container_label_filter with an empty segment",
			mutate: func(c *Config) { c.Docker.ContainerLabelFilter = "a=b,,c=d" },
			want:   []string{"docker.container_label_filter", "segment 2"},
		},
		{
			name:   "pty shell relative",
			mutate: func(c *Config) { c.PTY.Shell = "bash" },
			want:   []string{"pty.shell", "absolute path"},
		},
		{
			name:   "pty idle_timeout negative",
			mutate: func(c *Config) { c.PTY.IdleTimeout = Duration(-time.Second) },
			want:   []string{"pty.idle_timeout", "must be greater than zero"},
		},
		{
			name:   "pty max_sessions negative",
			mutate: func(c *Config) { c.PTY.MaxSessions = -1 },
			want:   []string{"pty.max_sessions", "must be at least 1"},
		},
		{
			name:   "synthetic block without a scenario",
			mutate: func(c *Config) { c.Synthetic = &Synthetic{Seed: 1} },
			want:   []string{"synthetic.scenario", "must not be empty"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := configBaseConfig(root)
			tc.mutate(cfg)

			err := cfg.Validate()
			configAssertInvalid(t, err, tc.want...)
			for _, text := range tc.notWant {
				if strings.Contains(err.Error(), text) {
					t.Errorf("error %q leaks %q", err, text)
				}
			}
		})
	}
}

// TestLoadRejectsWrittenZero covers the keys a file may state as zero. A key
// that is absent takes its default, but a key the file writes must state a
// usable value: an explicit 0s or 0 is a mistake, and silently replacing it with
// the default would hide a typo an operator meant to see. A zero in a struct
// built in code is treated as unset instead — that is the defaulting
// TestValidateAppliesDefaultsToZeroValue pins — so these cases have to go
// through the YAML file.
func TestLoadRejectsWrittenZero(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		body  string
		field string
	}{
		{
			name:  "report_interval as zero",
			body:  validConfigYAML + "report_interval: 0s\n",
			field: "report_interval",
		},
		{
			name:  "report_interval negative",
			body:  validConfigYAML + "report_interval: -30s\n",
			field: "report_interval",
		},
		{
			name:  "pty idle_timeout as zero",
			body:  validConfigYAML + "pty:\n  idle_timeout: 0s\n",
			field: "pty.idle_timeout",
		},
		{
			name:  "pty idle_timeout negative",
			body:  validConfigYAML + "pty:\n  idle_timeout: -5m\n",
			field: "pty.idle_timeout",
		},
		{
			name:  "pty max_sessions as zero",
			body:  validConfigYAML + "pty:\n  max_sessions: 0\n",
			field: "pty.max_sessions",
		},
		{
			name:  "pty max_sessions negative",
			body:  validConfigYAML + "pty:\n  max_sessions: -2\n",
			field: "pty.max_sessions",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatalf("Load = %+v, want a rejection of the written value", cfg)
			}
			configAssertInvalid(t, err, tc.field)
		})
	}
}

// TestValidateAcceptsTheIntervalAndSpoolBounds pins the inclusive ends of the
// two bounded ranges, so an off-by-one widening or narrowing of either is a
// failure rather than a silent change of what a host may configure.
func TestValidateAcceptsTheIntervalAndSpoolBounds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		interval time.Duration
		spool    int64
	}{
		{"shortest interval and smallest spool", 5 * time.Second, 1048576},
		{"longest interval and largest spool", 300 * time.Second, 1073741824},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := configBaseConfig(t.TempDir())
			cfg.ReportInterval = Duration(tc.interval)
			cfg.SpoolMaxBytes = tc.spool
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate at report_interval %s and spool_max_bytes %d: %v", tc.interval, tc.spool, err)
			}
		})
	}
}

// TestValidateAcceptsAWidenedRegistryAllowlist is the positive half of the
// registry rules: bare hosts with a dot, without one, and in any letter case
// validate, reach Docker.Allowlist unchanged, and leave the rest of the
// allowlist at its defaults.
func TestValidateAcceptsAWidenedRegistryAllowlist(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	cfg, err := Load(writeConfig(t, fmt.Sprintf(`backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
state_dir: %s
docker:
  registry_allowlist: [docker.io, ghcr.io, localhost, DOCKER.IO]
`, filepath.Join(root, "state"))))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	want := []string{"docker.io", "ghcr.io", "localhost", "DOCKER.IO"}
	if !reflect.DeepEqual(cfg.Docker.RegistryAllowlist, want) {
		t.Fatalf("RegistryAllowlist = %v, want %v", cfg.Docker.RegistryAllowlist, want)
	}

	allow, err := cfg.Docker.Allowlist()
	if err != nil {
		t.Fatalf("Allowlist: %v", err)
	}
	if !reflect.DeepEqual(allow.Registries, want) {
		t.Errorf("Allowlist registries = %v, want %v", allow.Registries, want)
	}
	if allow.SocketPath != DefaultDockerSocketPath {
		t.Errorf("Allowlist socket = %q, want the default %q", allow.SocketPath, DefaultDockerSocketPath)
	}
	if len(allow.Images) != 0 {
		t.Errorf("Allowlist images = %v, want none for an unset image allowlist", allow.Images)
	}
	if len(allow.ContainerLabels) != 0 {
		t.Errorf("Allowlist labels = %v, want none for an unset filter", allow.ContainerLabels)
	}
}

// TestValidateAcceptsEveryDocumentedShape carries one valid configuration
// through every shape the package documents at once — both deployment kinds,
// all three check kinds, two log sources under two roots, a populated image
// allowlist, a label filter and a synthetic block — so the acceptance side of
// each rule is pinned beside its rejection.
func TestValidateAcceptsEveryDocumentedShape(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	other := t.TempDir()

	systemd := validTarget(root)
	systemd.ID = "web"
	systemd.ServiceKind = "systemd"
	systemd.ServiceName = "nginx.service"
	systemd.ComposeFile = ""

	compose := validTarget(root)
	compose.ID = "api"

	cfg := &Config{
		BackendURL:     "https://fleetview.example",
		HostID:         "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:      filepath.Join(root, "agent.token"),
		ReportInterval: Duration(45 * time.Second),
		StateDir:       filepath.Join(root, "state"),
		SpoolMaxBytes:  2 << 20,
		LogSources: []LogSource{
			validSource(root),
			{ID: "access", Path: filepath.Join(other, "access.log"), AllowedRoots: []string{other}},
		},
		DeploymentTargets: []DeploymentTarget{systemd, compose},
		ServiceChecks: []ServiceCheck{
			validCheck(),
			{ID: "health", Kind: "http", Target: "127.0.0.1", Port: 8080, Path: "/healthz", IntervalSeconds: 30},
			{ID: "redis-process", Kind: "process", Target: "redis-server", IntervalSeconds: 60},
		},
		PTY: PTY{Shell: "/bin/bash", IdleTimeout: Duration(5 * time.Minute), MaxSessions: 3},
		Docker: Docker{
			SocketPath:           "/var/run/docker.sock",
			RegistryAllowlist:    []string{"docker.io", "ghcr.io"},
			ImageAllowlist:       []string{`^nginx:[0-9.]+$`, `^redis:7`},
			ContainerLabelFilter: "fleetview.host=sim-host-a",
		},
		Synthetic: &Synthetic{Scenario: "fixtures/scenarios/steady.yaml", Seed: 7},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate of a configuration in every documented shape: %v", err)
	}

	allow, err := cfg.Docker.Allowlist()
	if err != nil {
		t.Fatalf("Allowlist: %v", err)
	}
	if len(allow.Images) != 2 {
		t.Errorf("Allowlist images = %d, want the two compiled patterns", len(allow.Images))
	}
	if !allow.Images[0].MatchString("nginx:1.27") {
		t.Errorf("Allowlist images[0] does not match nginx:1.27")
	}
	if allow.Images[0].MatchString("redis:7") {
		t.Errorf("Allowlist images[0] matches redis:7; the pattern should narrow the pulls")
	}
	if !reflect.DeepEqual(allow.ContainerLabels, map[string]string{"fleetview.host": "sim-host-a"}) {
		t.Errorf("Allowlist labels = %v, want the one configured pair", allow.ContainerLabels)
	}
}

// ---------------------------------------------------------------------------
// config.sync and the effective configuration
// ---------------------------------------------------------------------------

// syncAnchor is the log root a base configuration grants for the config.sync
// cases: the same root deploy/agent/agent.yaml.example names, so a pushed source
// is judged against a realistic anchor.
const syncAnchor = "/var/log/fleetview"

// syncRepo and syncComposeFile are the deployment paths a base configuration
// grants for the config.sync cases: the checkout and the compose file
// deploy/agent/agent.yaml.example names, so a pushed target is judged against
// the same anchors a real host carries.
const (
	syncRepo        = "/srv/app"
	syncComposeFile = "/srv/app/docker-compose.yml"
)

// syncBase loads a configuration that grants syncAnchor and the deployment
// paths syncRepo and syncComposeFile, and keeps its state in a fresh directory,
// so a push is admitted or refused against real anchors and its effective file
// lands nowhere a test has to clean up.
func syncBase(t *testing.T) (*Config, string) {
	t.Helper()

	stateDir := filepath.Join(t.TempDir(), "state")
	base, err := Load(writeConfig(t, fmt.Sprintf(`backend_url: https://fleetview.example
host_id: 01JQ8Z6T9K4M2X5V7B1C3D5E7F
state_dir: %s
log_sources:
  - id: app
    path: %s/app.log
    allowed_roots: [%s]
deployment_targets:
  - id: api
    repo_path: %s
    remote: origin
    branch: main
    service_kind: compose
    service_name: api
    compose_file: %s
`, stateDir, syncAnchor, syncAnchor, syncRepo, syncComposeFile)))
	if err != nil {
		t.Fatalf("Load base config: %v", err)
	}
	return base, stateDir
}

// TestApplySyncPersistsAndReloads walks the whole push path: the payload is
// validated against the local anchors, a new configuration is returned, the
// receiver is left untouched, the payload is persisted at mode 0600 and
// atomically, and a restart reproduces the same configuration from the effective
// file.
func TestApplySyncPersistsAndReloads(t *testing.T) {
	t.Parallel()

	base, stateDir := syncBase(t)

	payload := fmt.Sprintf(`{
  "log_sources": [{"id": "app", "path": "%s/app.log", "allowed_roots": ["%s"]}],
  "deployment_targets": [{"id": "api", "repo_path": "/srv/app", "remote": "origin", "branch": "main", "service_kind": "compose", "service_name": "api", "compose_file": "/srv/app/docker-compose.yml"}],
  "service_checks": [{"id": "redis-tcp", "kind": "tcp", "target": "127.0.0.1", "port": 6379}]
}`, syncAnchor, syncAnchor)

	before := snapshotConfig(base)
	next, rejected, err := base.ApplySync([]byte(payload))
	if err != nil {
		t.Fatalf("ApplySync: %v", err)
	}
	if next == nil {
		t.Fatal("ApplySync returned no configuration and no error")
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplySync rejected %+v, want every pushed entry admitted", rejected)
	}

	if len(next.LogSources) != 1 || next.LogSources[0].ID != "app" || next.LogSources[0].Path != syncAnchor+"/app.log" {
		t.Errorf("next.LogSources = %+v, want the pushed source", next.LogSources)
	}
	if len(next.DeploymentTargets) != 1 || next.DeploymentTargets[0].ServiceKind != "compose" ||
		next.DeploymentTargets[0].ComposeFile != "/srv/app/docker-compose.yml" {
		t.Errorf("next.DeploymentTargets = %+v, want the pushed compose target", next.DeploymentTargets)
	}
	if len(next.ServiceChecks) != 1 || next.ServiceChecks[0].Port != 6379 {
		t.Errorf("next.ServiceChecks = %+v, want the pushed tcp check", next.ServiceChecks)
	}

	// The receiver keeps the configuration the collectors and the report loop
	// were handed; only the caller's adoption of the new one changes anything.
	if after := snapshotConfig(base); !reflect.DeepEqual(before, after) {
		t.Errorf("ApplySync changed its receiver:\nbefore: %+v\nafter:  %+v", before, after)
	}

	fi, err := os.Stat(EffectivePath(stateDir))
	if err != nil {
		t.Fatalf("stat effective file: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Errorf("effective file mode = %o, want 600", perm)
	}
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		t.Fatalf("read state dir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != EffectiveConfigFileName {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Errorf("state dir holds %v, want only %s", names, EffectiveConfigFileName)
	}

	// The restart path: read the effective file and merge it onto the same YAML
	// configuration, which must reproduce what the push produced.
	reloaded, err := LoadEffective(stateDir)
	if err != nil {
		t.Fatalf("LoadEffective: %v", err)
	}
	var pushed SyncPayload
	if err := json.Unmarshal([]byte(payload), &pushed); err != nil {
		t.Fatalf("decode the payload this test pushed: %v", err)
	}
	if !reflect.DeepEqual(reloaded, pushed) {
		t.Errorf("reloaded payload = %+v, want the pushed one %+v", reloaded, pushed)
	}

	restarted, rejected, err := base.ApplyManaged(reloaded)
	if err != nil {
		t.Fatalf("ApplyManaged of the reloaded payload: %v", err)
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplyManaged of the reloaded payload rejected %+v, want none", rejected)
	}
	if !reflect.DeepEqual(restarted.LogSources, next.LogSources) ||
		!reflect.DeepEqual(restarted.DeploymentTargets, next.DeploymentTargets) ||
		!reflect.DeepEqual(restarted.ServiceChecks, next.ServiceChecks) {
		t.Errorf("the restart path produced %+v, want %+v", restarted, next)
	}
}

// TestApplySyncRefusesAnOutOfAnchorEntry covers the anchor rule and the shape of
// a refusal: a pushed entry outside the roots the host administrator granted is
// left out of the admitted configuration and reported as one Rejection naming
// the list, the pushed index, the pushed id and the agent's own message, while
// the entries around it still apply. The receiver is untouched, and the
// effective file holds the admitted subset rather than the raw push.
func TestApplySyncRefusesAnOutOfAnchorEntry(t *testing.T) {
	t.Parallel()

	payload := []byte(fmt.Sprintf(`{"log_sources":[{"id":"shadow","path":"/etc/shadow","allowed_roots":["%s"]}]}`, syncAnchor))

	t.Run("the refused entry is reported and left out of the admitted list", func(t *testing.T) {
		t.Parallel()

		base, stateDir := syncBase(t)
		before := snapshotConfig(base)

		next, rejected, err := base.ApplySync(payload)
		if err != nil {
			t.Fatalf("ApplySync = %v, want the push admitted with its one entry refused", err)
		}
		if next == nil {
			t.Fatal("ApplySync returned no configuration and no error")
		}
		if len(next.LogSources) != 0 {
			t.Errorf("admitted log sources = %+v, want the refused source left out", next.LogSources)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListLogSources,
			Index:  0,
			ID:     "shadow",
			Reason: fmt.Sprintf(`log_sources[0].path "/etc/shadow" is outside the locally granted roots [%s]`, syncAnchor),
		})
		if after := snapshotConfig(base); !reflect.DeepEqual(before, after) {
			t.Errorf("an applied push changed its receiver:\nbefore: %+v\nafter:  %+v", before, after)
		}
		effective, err := LoadEffective(stateDir)
		if err != nil {
			t.Fatalf("LoadEffective: %v", err)
		}
		if len(effective.LogSources) != 0 {
			t.Errorf("effective log sources = %+v, want the admitted subset (none)", effective.LogSources)
		}
	})

	t.Run("a valid sibling entry still applies", func(t *testing.T) {
		t.Parallel()

		base, stateDir := syncBase(t)
		mixed := []byte(fmt.Sprintf(
			`{"log_sources":[`+
				`{"id":"shadow","path":"/etc/shadow","allowed_roots":["/etc"]},`+
				`{"id":"kept","path":"%s/kept.log","allowed_roots":["%s"]}]}`,
			syncAnchor, syncAnchor))

		next, rejected, err := base.ApplySync(mixed)
		if err != nil {
			t.Fatalf("ApplySync = %v, want the valid sibling admitted", err)
		}
		if len(next.LogSources) != 1 || next.LogSources[0].ID != "kept" {
			t.Errorf("admitted log sources = %+v, want only the kept source", next.LogSources)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListLogSources,
			Index:  0,
			ID:     "shadow",
			Reason: fmt.Sprintf(`log_sources[0].path "/etc/shadow" is outside the locally granted roots [%s]`, syncAnchor),
		})
		effective, err := LoadEffective(stateDir)
		if err != nil {
			t.Fatalf("LoadEffective: %v", err)
		}
		if len(effective.LogSources) != 1 || effective.LogSources[0].ID != "kept" {
			t.Errorf("effective log sources = %+v, want the admitted subset", effective.LogSources)
		}
	})

	t.Run("an existing effective file is replaced by the admitted subset", func(t *testing.T) {
		t.Parallel()

		base, stateDir := syncBase(t)
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatalf("create state dir: %v", err)
		}
		sentinel := fmt.Sprintf(`{"log_sources":[{"id":"kept","path":"%s/kept.log","allowed_roots":["%s"]}]}`+"\n", syncAnchor, syncAnchor)
		configWriteFile(t, EffectivePath(stateDir), sentinel)

		next, rejected, err := base.ApplySync(payload)
		if err != nil {
			t.Fatalf("ApplySync = %v, want the push admitted with its one entry refused", err)
		}
		if len(next.LogSources) != 0 || len(rejected) != 1 {
			t.Fatalf("ApplySync admitted %+v with %+v, want nothing admitted and one refusal", next, rejected)
		}
		got, err := LoadEffective(stateDir)
		if err != nil {
			t.Fatalf("LoadEffective: %v", err)
		}
		if len(got.LogSources) != 0 {
			t.Errorf("effective log sources = %+v, want the admitted subset (none)", got.LogSources)
		}
	})
}

// assertRejections compares the rejections a push returned against the ones the
// case expects, member by member, so a refusal that names the wrong list, index,
// id or message fails.
func assertRejections(t *testing.T, got []Rejection, want ...Rejection) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("rejections = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("rejection[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestApplySyncRefusesAPushedRootEscape is the guard that keeps the anchor rule
// from being decorative: without it a compromised control plane could push
// allowed_roots: ["/"] beside its own log path and read anything on the host.
// The pushed source is refused entry by entry and the refusal names the widened
// root it named for itself.
func TestApplySyncRefusesAPushedRootEscape(t *testing.T) {
	t.Parallel()

	t.Run("a pushed root of the filesystem is refused", func(t *testing.T) {
		t.Parallel()

		base, _ := syncBase(t)
		before := snapshotConfig(base)

		payload := fmt.Sprintf(`{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["/"]}]}`, syncAnchor)
		next, rejected, err := base.ApplySync([]byte(payload))
		if err != nil {
			t.Fatalf("ApplySync = %v, want the widened root refused entry by entry", err)
		}
		if len(next.LogSources) != 0 {
			t.Errorf("admitted log sources = %+v, want the refused source left out", next.LogSources)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListLogSources,
			Index:  0,
			ID:     "app",
			Reason: fmt.Sprintf(`log_sources[0].allowed_roots[0] "/" is outside the locally granted roots [%s]`, syncAnchor),
		})
		if after := snapshotConfig(base); !reflect.DeepEqual(before, after) {
			t.Errorf("an applied push changed its receiver:\nbefore: %+v\nafter:  %+v", before, after)
		}
	})

	t.Run("a parent of the granted root is refused", func(t *testing.T) {
		t.Parallel()

		base, _ := syncBase(t)
		payload := fmt.Sprintf(`{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["/var/log"]}]}`, syncAnchor)
		next, rejected, err := base.ApplySync([]byte(payload))
		if err != nil {
			t.Fatalf("ApplySync = %v, want the root above the grant refused entry by entry", err)
		}
		if len(next.LogSources) != 0 {
			t.Errorf("admitted log sources = %+v, want the refused source left out", next.LogSources)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListLogSources,
			Index:  0,
			ID:     "app",
			Reason: fmt.Sprintf(`log_sources[0].allowed_roots[0] "/var/log" is outside the locally granted roots [%s]`, syncAnchor),
		})
	})

	t.Run("a host that granted no root accepts no source", func(t *testing.T) {
		t.Parallel()

		stateDir := filepath.Join(t.TempDir(), "state")
		base, err := Load(writeConfig(t, validConfigYAML+"state_dir: "+stateDir+"\n"))
		if err != nil {
			t.Fatalf("Load base config: %v", err)
		}

		payload := fmt.Sprintf(`{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["%s"]}]}`, syncAnchor, syncAnchor)
		next, rejected, err := base.ApplySync([]byte(payload))
		if err != nil {
			t.Fatalf("ApplySync = %v, want the source refused entry by entry", err)
		}
		if len(next.LogSources) != 0 {
			t.Errorf("admitted log sources = %+v, want no source admitted on a host that granted nothing", next.LogSources)
		}
		assertRejections(t, rejected, Rejection{
			List:   ListLogSources,
			Index:  0,
			ID:     "app",
			Reason: fmt.Sprintf(`log_sources[0].path "%s/app.log" is outside the locally granted roots []`, syncAnchor),
		})
	})
}

// TestApplySyncRejectsUnknownFields pins the strict payload decode. It is
// deliberately the opposite of LoadEffective, which ignores unknown fields
// because the effective file is local state a later agent version may have
// written; a push is refused instead, so a reshaped payload cannot decode to a
// zero-valued configuration that clears all three managed lists.
func TestApplySyncRejectsUnknownFields(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{
			name:    "unknown top-level field",
			payload: fmt.Sprintf(`{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["%s"]}],"future_field":1}`, syncAnchor, syncAnchor),
			want:    "future_field",
		},
		{
			name:    "unknown field inside a log source",
			payload: fmt.Sprintf(`{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["%s"],"future_field":"x"}]}`, syncAnchor, syncAnchor),
			want:    "future_field",
		},
		{
			name:    "payload wrapped in an envelope object",
			payload: fmt.Sprintf(`{"config":{"log_sources":[{"id":"app","path":"%s/app.log","allowed_roots":["%s"]}]}}`, syncAnchor, syncAnchor),
			want:    "config",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			base, stateDir := syncBase(t)
			before := snapshotConfig(base)

			next, rejected, err := base.ApplySync([]byte(tc.payload))
			if err == nil {
				t.Fatalf("ApplySync = %+v, want a rejection of the unknown field", next)
			}
			if next != nil || rejected != nil {
				t.Errorf("ApplySync returned %+v and %+v beside its error, want neither", next, rejected)
			}
			configAssertInvalid(t, err, "decode config.sync payload", tc.want)
			if after := snapshotConfig(base); !reflect.DeepEqual(before, after) {
				t.Errorf("a refused push changed its receiver:\nbefore: %+v\nafter:  %+v", before, after)
			}
			if _, statErr := os.Stat(EffectivePath(stateDir)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("stat effective file = %v, want it absent after a refused push", statErr)
			}
		})
	}
}

// TestApplySyncRejectsMalformedJSON covers every shape that is not the one JSON
// object the frame contract states: a decode failure, a bare null that would
// otherwise clear every list, an array, a scalar, a trailing value and an empty
// payload. None writes an effective file or changes the receiver.
func TestApplySyncRejectsMalformedJSON(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		payload string
	}{
		{"not json", "{not json"},
		{"bare null", "null"},
		{"array", "[]"},
		{"scalar", `"log_sources"`},
		{"trailing value", `{"log_sources":[]} {"service_checks":[]}`},
		{"empty", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			base, stateDir := syncBase(t)
			before := snapshotConfig(base)

			next, rejected, err := base.ApplySync([]byte(tc.payload))
			if err == nil {
				t.Fatalf("ApplySync(%q) = %+v, want a rejection", tc.payload, next)
			}
			if next != nil || rejected != nil {
				t.Errorf("ApplySync returned %+v and %+v beside its error, want neither", next, rejected)
			}
			configAssertInvalid(t, err, "decode config.sync payload")
			if after := snapshotConfig(base); !reflect.DeepEqual(before, after) {
				t.Errorf("a malformed payload changed the receiver:\nbefore: %+v\nafter:  %+v", before, after)
			}
			if _, statErr := os.Stat(EffectivePath(stateDir)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("stat effective file = %v, want it absent after a malformed payload", statErr)
			}
		})
	}
}

// TestApplyManagedDoesNotPersist pins the split between the two entry points:
// ApplyManaged is the in-memory merge the channel handler uses, and only
// ApplySync writes the effective file.
func TestApplyManagedDoesNotPersist(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	base := configBaseConfig(root)
	// The local file grants the checkout the push below names, so the pushed
	// target sits inside a granted deployment path and is admitted.
	base.DeploymentTargets = []DeploymentTarget{validTarget(root)}
	if err := base.Validate(); err != nil {
		t.Fatalf("Validate base config: %v", err)
	}

	next, rejected, err := base.ApplyManaged(SyncPayload{
		LogSources:        []LogSource{validSource(root)},
		DeploymentTargets: []DeploymentTarget{validTarget(root)},
		ServiceChecks:     []ServiceCheck{validCheck()},
	})
	if err != nil {
		t.Fatalf("ApplyManaged: %v", err)
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplyManaged rejected %+v, want every pushed entry admitted", rejected)
	}
	if len(next.LogSources) != 1 || len(next.DeploymentTargets) != 1 || len(next.ServiceChecks) != 1 {
		t.Fatalf("ApplyManaged returned %+v, want all three pushed lists", next)
	}
	if _, statErr := os.Stat(base.StateDir); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("stat state dir = %v, want ApplyManaged to persist nothing", statErr)
	}
	if _, statErr := os.Stat(EffectivePath(base.StateDir)); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("stat effective file = %v, want ApplyManaged to persist nothing", statErr)
	}
}

// TestLoadEffectiveMissing pins the normal first run: an absent effective file
// is reported as ErrNoEffectiveConfig wrapping fs.ErrNotExist, names its path,
// and yields the zero payload so a caller cannot mistake it for a push.
func TestLoadEffectiveMissing(t *testing.T) {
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
}

// TestLoadEffectiveCorruptNeverBlocksStartup pins the startup contract: a
// corrupt effective file is reported with its path so the operator can find it,
// and startup from the YAML configuration proceeds anyway. A bad file is local
// state, never a reason to refuse to start an agent that a host depends on.
func TestLoadEffectiveCorruptNeverBlocksStartup(t *testing.T) {
	t.Parallel()

	t.Run("the corrupt file is reported with its path", func(t *testing.T) {
		t.Parallel()

		stateDir := t.TempDir()
		configWriteFile(t, EffectivePath(stateDir), "{not json\n")

		_, err := LoadEffective(stateDir)
		if err == nil {
			t.Fatal("LoadEffective of a corrupt file = nil, want an error")
		}
		if errors.Is(err, ErrNoEffectiveConfig) {
			t.Errorf("error %v reports a missing file; a corrupt file is present", err)
		}
		if !strings.Contains(err.Error(), "decode effective configuration") {
			t.Errorf("error %q does not say the file failed to decode", err)
		}
		if !strings.Contains(err.Error(), EffectivePath(stateDir)) {
			t.Errorf("error %q does not name %s", err, EffectivePath(stateDir))
		}
	})

	t.Run("startup from the YAML file still succeeds", func(t *testing.T) {
		t.Parallel()

		stateDir := t.TempDir()
		configWriteFile(t, EffectivePath(stateDir), "{not json\n")

		cfg, err := Load(writeConfig(t, validConfigYAML+"state_dir: "+stateDir+"\n"))
		if err != nil {
			t.Fatalf("Load beside a corrupt effective file: %v", err)
		}
		if cfg == nil || cfg.BackendURL != "https://fleetview.example" {
			t.Fatalf("Load returned %+v, want a usable configuration", cfg)
		}
		if got := cfg.ReportInterval.Duration(); got != DefaultReportInterval {
			t.Errorf("ReportInterval = %s, want the default %s", got, DefaultReportInterval)
		}
		if _, err := LoadEffective(stateDir); err == nil {
			t.Error("LoadEffective of the corrupt file = nil, want the reported error the caller logs and ignores")
		}
	})
}

// TestEffectivePath pins the one place the effective file's location is computed.
func TestEffectivePath(t *testing.T) {
	t.Parallel()

	want := filepath.Join("/var/lib/fleetview", EffectiveConfigFileName)
	if got := EffectivePath("/var/lib/fleetview"); got != want {
		t.Errorf("EffectivePath = %q, want %q", got, want)
	}
	if got := EffectivePath("/var/lib/fleetview"); got != "/var/lib/fleetview/config.effective.json" {
		t.Errorf("EffectivePath = %q, want /var/lib/fleetview/config.effective.json", got)
	}
}

// TestApplySyncDoesNotCarryHostSettings pins the boundary of a push: the managed
// subset is log sources, deployment targets and service checks, and nothing
// else. Every other key is host administrator configuration, so a payload that
// names one is refused rather than applied, and the host's own settings stay as
// they were.
func TestApplySyncDoesNotCarryHostSettings(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		payload string
		key     string
	}{
		{"backend_url", `{"backend_url":"https://evil.example"}`, "backend_url"},
		{"host_id", `{"host_id":"01JQ8Z6T9K4M2X5V7B1C3D5E7G"}`, "host_id"},
		{"state_dir", `{"state_dir":"/tmp/elsewhere"}`, "state_dir"},
		{"token_file", `{"token_file":"/tmp/elsewhere.token"}`, "token_file"},
		{"report_interval", `{"report_interval":"5s"}`, "report_interval"},
		{"spool_max_bytes", `{"spool_max_bytes":1048576}`, "spool_max_bytes"},
		{"docker", `{"docker":{"socket_path":"/tmp/elsewhere.sock"}}`, "docker"},
		{"pty", `{"pty":{"shell":"/bin/bash","max_sessions":1}}`, "pty"},
		{"synthetic", `{"synthetic":{"scenario":"fixtures/scenarios/steady.yaml"}}`, "synthetic"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			base, stateDir := syncBase(t)
			before := snapshotConfig(base)

			next, rejected, err := base.ApplySync([]byte(tc.payload))
			if err == nil {
				t.Fatalf("ApplySync = %+v, want a rejection of %s", next, tc.key)
			}
			if next != nil || rejected != nil {
				t.Errorf("ApplySync returned %+v and %+v beside its error, want neither", next, rejected)
			}
			configAssertInvalid(t, err, "decode config.sync payload", tc.key)

			after := snapshotConfig(base)
			if !reflect.DeepEqual(before, after) {
				t.Errorf("a refused push changed the host's settings:\nbefore: %+v\nafter:  %+v", before, after)
			}
			if after.BackendURL != "https://fleetview.example" || after.HostID != "01JQ8Z6T9K4M2X5V7B1C3D5E7F" || after.StateDir != stateDir {
				t.Errorf("host settings = %q/%q/%q, want the configured values", after.BackendURL, after.HostID, after.StateDir)
			}
			if after.PTY.MaxSessions != DefaultPTYMaxSessions || after.Docker.SocketPath != DefaultDockerSocketPath {
				t.Errorf("host settings = pty %+v docker %+v, want the configured values", after.PTY, after.Docker)
			}
			if _, statErr := os.Stat(EffectivePath(stateDir)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("stat effective file = %v, want it absent after a refused push", statErr)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Parity with the documented example
// ---------------------------------------------------------------------------

// TestEveryDocumentedKeyDecodes loads the allKeysYAML constant — the inline
// mirror of deploy/agent/agent.yaml.example — and spot-checks one value per
// block, so a key that stops decoding, or a value that lands in the wrong field,
// fails here whether or not the example file is present.
//
// The constant and deploy/agent/agent.yaml.example must stay in lockstep: both
// carry every key this version declares, and the decoder rejects unknown keys.
func TestEveryDocumentedKeyDecodes(t *testing.T) {
	t.Parallel()

	cfg, err := Load(writeConfig(t, allKeysYAML))
	if err != nil {
		t.Fatalf("Load allKeysYAML: %v", err)
	}

	if cfg.BackendURL != "https://fleetview.example" {
		t.Errorf("BackendURL = %q, want the documented example's control plane", cfg.BackendURL)
	}
	if cfg.HostID != "01JQ8Z6T9K4M2X5V7B1C3D5E7F" {
		t.Errorf("HostID = %q, want the documented ULID", cfg.HostID)
	}
	if cfg.TokenFile != "/etc/fleetview/agent.token" {
		t.Errorf("TokenFile = %q, want the documented default", cfg.TokenFile)
	}
	if got := cfg.ReportInterval.Duration(); got != 30*time.Second {
		t.Errorf("ReportInterval = %s, want 30s", got)
	}
	if cfg.StateDir != "/var/lib/fleetview" {
		t.Errorf("StateDir = %q, want /var/lib/fleetview", cfg.StateDir)
	}
	if cfg.SpoolMaxBytes != 67108864 {
		t.Errorf("SpoolMaxBytes = %d, want 67108864", cfg.SpoolMaxBytes)
	}

	if len(cfg.LogSources) != 1 {
		t.Fatalf("LogSources = %+v, want one source", cfg.LogSources)
	}
	source := cfg.LogSources[0]
	if source.ID != "app" || source.Path != "/var/log/fleetview/app.log" ||
		!reflect.DeepEqual(source.AllowedRoots, []string{"/var/log/fleetview"}) {
		t.Errorf("LogSources[0] = %+v, want the documented app source", source)
	}

	wantTarget := DeploymentTarget{
		ID:          "api",
		RepoPath:    "/srv/app",
		Remote:      "origin",
		Branch:      "main",
		ServiceKind: "compose",
		ServiceName: "api",
		ComposeFile: "/srv/app/docker-compose.yml",
	}
	if len(cfg.DeploymentTargets) != 1 || cfg.DeploymentTargets[0] != wantTarget {
		t.Errorf("DeploymentTargets = %+v, want %+v", cfg.DeploymentTargets, wantTarget)
	}

	wantCheck := ServiceCheck{
		ID:              "redis-tcp",
		Name:            "redis tcp",
		Kind:            "tcp",
		Target:          "127.0.0.1",
		Port:            6379,
		Path:            "/",
		IntervalSeconds: 30,
	}
	if len(cfg.ServiceChecks) != 1 || cfg.ServiceChecks[0] != wantCheck {
		t.Errorf("ServiceChecks = %+v, want %+v", cfg.ServiceChecks, wantCheck)
	}

	if cfg.PTY.Shell != "/bin/sh" || cfg.PTY.MaxSessions != 2 {
		t.Errorf("PTY = %+v, want /bin/sh with 2 sessions", cfg.PTY)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != 15*time.Minute {
		t.Errorf("PTY.IdleTimeout = %s, want 15m", got)
	}

	if cfg.Docker.SocketPath != "/var/run/docker.sock" {
		t.Errorf("Docker.SocketPath = %q, want /var/run/docker.sock", cfg.Docker.SocketPath)
	}
	if !reflect.DeepEqual(cfg.Docker.RegistryAllowlist, []string{"docker.io", "ghcr.io"}) {
		t.Errorf("Docker.RegistryAllowlist = %v, want [docker.io ghcr.io]", cfg.Docker.RegistryAllowlist)
	}
	if !reflect.DeepEqual(cfg.Docker.ImageAllowlist, []string{`^nginx:[0-9.]+$`}) {
		t.Errorf("Docker.ImageAllowlist = %v, want the one documented pattern", cfg.Docker.ImageAllowlist)
	}
	if cfg.Docker.ContainerLabelFilter != "fleetview.host=sim-host-a" {
		t.Errorf("Docker.ContainerLabelFilter = %q, want fleetview.host=sim-host-a", cfg.Docker.ContainerLabelFilter)
	}

	if cfg.Synthetic == nil {
		t.Fatal("Synthetic = nil, want the block the file set")
	}
	if cfg.Synthetic.Scenario != "fixtures/scenarios/steady.yaml" || cfg.Synthetic.Seed != 7 {
		t.Errorf("Synthetic = %+v, want the documented scenario with seed 7", cfg.Synthetic)
	}
}

// TestExampleFileParity loads deploy/agent/agent.yaml.example itself. Because
// the decoder rejects unknown keys, a key either side forgets makes this fail:
// the example is what an operator copies, so it has to be loadable by this
// version of the package.
//
// The file belongs to the deploy folder's deliverables, so an absent one is a
// skip rather than a failure — allKeysYAML still asserts the key set.
func TestExampleFileParity(t *testing.T) {
	t.Parallel()

	path := filepath.Join("..", "..", "..", "deploy", "agent", "agent.yaml.example")
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			t.Skipf("deploy/agent/agent.yaml.example is absent at %s: it is the deploy folder's deliverable; allKeysYAML carries the key set instead", path)
		}
		t.Fatalf("stat %s: %v", path, err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load %s: %v", path, err)
	}
	if cfg.BackendURL == "" || cfg.HostID == "" {
		t.Errorf("the documented example loaded to %+v, want its backend_url and host_id", cfg)
	}
	if !filepath.IsAbs(cfg.TokenFile) || !filepath.IsAbs(cfg.StateDir) || !filepath.IsAbs(cfg.PTY.Shell) {
		t.Errorf("the documented example loaded to %+v, want absolute token_file, state_dir and pty.shell", cfg)
	}
}

// ---------------------------------------------------------------------------
// Helpers the docker and channel consumers read
// ---------------------------------------------------------------------------

// TestDockerAllowlist pins what Docker.Allowlist hands internal/docker: the
// configured socket, a copied registry list, the image patterns Validate already
// compiled, and the parsed label filter — with defaults filled for a block that
// states none of them.
func TestDockerAllowlist(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	t.Run("a configured policy is handed over with its compiled patterns", func(t *testing.T) {
		t.Parallel()

		cfg := configBaseConfig(root)
		cfg.Docker = Docker{
			SocketPath:           filepath.Join(root, "docker.sock"),
			RegistryAllowlist:    []string{"docker.io", "ghcr.io"},
			ImageAllowlist:       []string{`^nginx:[0-9.]+$`},
			ContainerLabelFilter: "fleetview.host=a,role=web",
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}

		allow, err := cfg.Docker.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if allow.SocketPath != cfg.Docker.SocketPath {
			t.Errorf("SocketPath = %q, want %q", allow.SocketPath, cfg.Docker.SocketPath)
		}
		if !reflect.DeepEqual(allow.Registries, []string{"docker.io", "ghcr.io"}) {
			t.Errorf("Registries = %v, want the configured list", allow.Registries)
		}
		if len(allow.Images) != 1 {
			t.Fatalf("Images = %v, want the one compiled pattern", allow.Images)
		}
		if !allow.Images[0].MatchString("nginx:1.27") {
			t.Errorf("Images[0] does not match a reference the policy permits")
		}
		if allow.Images[0].MatchString("redis:7") {
			t.Errorf("Images[0] matches a reference outside the policy")
		}
		wantLabels := map[string]string{"fleetview.host": "a", "role": "web"}
		if !reflect.DeepEqual(allow.ContainerLabels, wantLabels) {
			t.Errorf("ContainerLabels = %v, want %v", allow.ContainerLabels, wantLabels)
		}

		// Copies, not aliases: a consumer that sorts or edits what it was handed
		// must not rewrite the configuration every other consumer reads.
		allow.Registries[0] = "evil.example"
		allow.Images[0] = nil

		again, err := cfg.Docker.Allowlist()
		if err != nil {
			t.Fatalf("second Allowlist: %v", err)
		}
		if !reflect.DeepEqual(cfg.Docker.RegistryAllowlist, []string{"docker.io", "ghcr.io"}) {
			t.Errorf("RegistryAllowlist = %v after mutating the returned slice", cfg.Docker.RegistryAllowlist)
		}
		if !reflect.DeepEqual(again.Registries, []string{"docker.io", "ghcr.io"}) {
			t.Errorf("the second Allowlist returned %v, want the configured registries", again.Registries)
		}
		if len(again.Images) != 1 || again.Images[0] != cfg.Docker.compiledImages[0] {
			t.Errorf("the second Allowlist = %v, want the expressions Validate already compiled", again.Images)
		}
	})

	t.Run("an empty label filter yields an empty map", func(t *testing.T) {
		t.Parallel()

		cfg := configBaseConfig(root)
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		allow, err := cfg.Docker.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if len(allow.ContainerLabels) != 0 {
			t.Errorf("ContainerLabels = %v, want an empty map for an unset filter", allow.ContainerLabels)
		}
	})

	t.Run("a zero Docker block takes the defaults", func(t *testing.T) {
		t.Parallel()

		allow, err := Docker{}.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if allow.SocketPath != DefaultDockerSocketPath {
			t.Errorf("SocketPath = %q, want the default %q", allow.SocketPath, DefaultDockerSocketPath)
		}
		if !reflect.DeepEqual(allow.Registries, []string{DefaultRegistry}) {
			t.Errorf("Registries = %v, want the default [%s]", allow.Registries, DefaultRegistry)
		}
		if len(allow.Images) != 0 {
			t.Errorf("Images = %v, want none for an unset image allowlist", allow.Images)
		}
		if len(allow.ContainerLabels) != 0 {
			t.Errorf("ContainerLabels = %v, want an empty map for an unset filter", allow.ContainerLabels)
		}
	})

	t.Run("an uncompiled image allowlist is compiled on demand", func(t *testing.T) {
		t.Parallel()

		allow, err := Docker{ImageAllowlist: []string{`^nginx:[0-9.]+$`}}.Allowlist()
		if err != nil {
			t.Fatalf("Allowlist: %v", err)
		}
		if len(allow.Images) != 1 || !allow.Images[0].MatchString("nginx:1.27") {
			t.Errorf("Images = %v, want the pattern compiled for a Docker block that was never validated", allow.Images)
		}
	})

	t.Run("an invalid image pattern is refused even without Validate", func(t *testing.T) {
		t.Parallel()

		allow, err := Docker{ImageAllowlist: []string{"("}}.Allowlist()
		if err == nil {
			t.Fatalf("Allowlist = %+v, want a rejection of the bad pattern", allow)
		}
		configAssertInvalid(t, err, "docker.image_allowlist[0]", "not a valid regular expression")
	})

	t.Run("a malformed label filter is refused without Validate", func(t *testing.T) {
		t.Parallel()

		allow, err := Docker{ContainerLabelFilter: "novalue"}.Allowlist()
		if err == nil {
			t.Fatalf("Allowlist = %+v, want a rejection of the malformed filter", allow)
		}
		configAssertInvalid(t, err, "docker.container_label_filter", "key=value")
	})
}

// TestPTYLimits pins the fallback internal/channel relies on: a zero-value PTY
// can never yield a zero session cap or a zero idle timeout.
func TestPTYLimits(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		pty     PTY
		shell   string
		timeout time.Duration
		session int
	}{
		{
			name:    "a zero value yields the documented limits",
			pty:     PTY{},
			shell:   "/bin/sh",
			timeout: 15 * time.Minute,
			session: 2,
		},
		{
			name:    "explicit values pass through",
			pty:     PTY{Shell: "/bin/bash", IdleTimeout: Duration(5 * time.Minute), MaxSessions: 4},
			shell:   "/bin/bash",
			timeout: 5 * time.Minute,
			session: 4,
		},
		{
			name:    "negative limits fall back to the defaults",
			pty:     PTY{Shell: "", IdleTimeout: Duration(-time.Minute), MaxSessions: -3},
			shell:   "/bin/sh",
			timeout: 15 * time.Minute,
			session: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			limits := tc.pty.Limits()
			if limits.Shell != tc.shell {
				t.Errorf("Shell = %q, want %q", limits.Shell, tc.shell)
			}
			if limits.IdleTimeout != tc.timeout {
				t.Errorf("IdleTimeout = %s, want %s", limits.IdleTimeout, tc.timeout)
			}
			if limits.MaxSessions != tc.session {
				t.Errorf("MaxSessions = %d, want %d", limits.MaxSessions, tc.session)
			}
		})
	}
}

// TestConfigExposesTokenPathOnly proves the package carries no credential: the
// only exported field whose name mentions a token is TokenFile, it is a string
// path, and Load never opens the file it names. The token itself is read by
// cmd/fleetview-agent/main.go, which is the one place that needs its value.
func TestConfigExposesTokenPathOnly(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeOf(Config{})
	var tokenFields, secretFields []string
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if !field.IsExported() {
			continue
		}
		name := strings.ToLower(field.Name)
		switch {
		case strings.Contains(name, "token"):
			tokenFields = append(tokenFields, field.Name)
			if field.Type.Kind() != reflect.String {
				t.Errorf("Config.%s has type %s, want a string path", field.Name, field.Type)
			}
		case strings.Contains(name, "secret"), strings.Contains(name, "password"), strings.Contains(name, "credential"):
			secretFields = append(secretFields, field.Name)
		}
	}
	if !reflect.DeepEqual(tokenFields, []string{"TokenFile"}) {
		t.Errorf("Config's exported token fields = %v, want only TokenFile", tokenFields)
	}
	if len(secretFields) != 0 {
		t.Errorf("Config exposes %v, want no field that could carry a secret", secretFields)
	}

	missing := filepath.Join(t.TempDir(), "absent", "agent.token")
	cfg, err := Load(writeConfig(t, validConfigYAML+"token_file: "+missing+"\n"))
	if err != nil {
		t.Fatalf("Load with a token_file that does not exist: %v", err)
	}
	if cfg.TokenFile != missing {
		t.Errorf("TokenFile = %q, want %q", cfg.TokenFile, missing)
	}
	if _, statErr := os.Stat(missing); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("stat %s = %v, want the token file to stay absent", missing, statErr)
	}
}

// TestDurationMarshalYAML pins the string form a replay or a diagnostic dump
// writes: a Duration renders as its Go duration string and decodes back to the
// same value through Load.
func TestDurationMarshalYAML(t *testing.T) {
	t.Parallel()

	rendered, err := yaml.Marshal(struct {
		IdleTimeout Duration `yaml:"idle_timeout"`
	}{IdleTimeout: Duration(90 * time.Minute)})
	if err != nil {
		t.Fatalf("yaml.Marshal: %v", err)
	}
	line := strings.TrimSpace(string(rendered))
	if line != "idle_timeout: 1h30m0s" {
		t.Fatalf("marshalled duration = %q, want %q", line, "idle_timeout: 1h30m0s")
	}

	cfg, err := Load(writeConfig(t, validConfigYAML+"pty:\n  "+line+"\n"))
	if err != nil {
		t.Fatalf("Load of the marshalled duration: %v", err)
	}
	if got := cfg.PTY.IdleTimeout.Duration(); got != 90*time.Minute {
		t.Errorf("PTY.IdleTimeout = %s, want 1h30m0s", got)
	}
}

// END OF FILE MARKER
