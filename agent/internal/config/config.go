// Package config is the only configuration source for fleetview-agent.
//
// The agent reads one YAML file at startup, validates it once, and treats the
// result as immutable for the rest of its life: the collector, the reporter,
// the control channel and the host-action handlers each hold the *Config they
// were given. The single mutation path is a validated config.sync push from
// the control plane, and even that never mutates the receiver — it returns a
// new *Config, which the agent adopts on its next cycle and persists to
// <state_dir>/config.effective.json.
//
// Every key decoded here is documented in deploy/agent/agent.yaml.example. The
// decoder rejects unknown keys, so the two files are edited together: a key
// carried only by this package is an undocumented setting, and a key carried
// only by the example is a startup failure for every operator who copies it.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// Constants, sentinel errors and the Duration type
// ---------------------------------------------------------------------------

// Defaults, bounds and file names. Callers and tests read these constants
// instead of repeating a literal, and deploy/agent/agent.yaml.example
// documents the same values.
const (
	// DefaultTokenFile is the path of the per-host agent token. The token itself
	// is read by the agent's main package; this package only names the file and
	// never opens it.
	DefaultTokenFile = "/etc/fleetview/agent.token"
	// DefaultStateDir holds the spool, the log tailer positions and the effective
	// configuration a config.sync push persists.
	DefaultStateDir = "/var/lib/fleetview"
	// DefaultSpoolMaxBytes is the 64 MB on-disk spool ceiling. The agent is
	// installed on every production server, so this is a footprint bound rather
	// than a per-host tuning knob.
	DefaultSpoolMaxBytes = int64(64 << 20)
	// DefaultReportInterval is the 30-second reporting cadence.
	DefaultReportInterval = 30 * time.Second
	// DefaultDockerSocketPath is the host's Docker daemon socket.
	DefaultDockerSocketPath = "/var/run/docker.sock"
	// DefaultRegistry is the only registry an image may be pulled from until a
	// host administrator widens docker.registry_allowlist.
	DefaultRegistry = "docker.io"
	// DefaultPTYShell is the shell a terminal session spawns when pty.shell is
	// unset; /bin/sh exists on every Linux host.
	DefaultPTYShell = "/bin/sh"
	// DefaultPTYIdleTimeout closes a terminal session that has been idle for
	// 15 minutes.
	DefaultPTYIdleTimeout = 15 * time.Minute
	// DefaultPTYMaxSessions is the number of concurrent terminal sessions one
	// host allows.
	DefaultPTYMaxSessions = 2
	// MinReportInterval is the shortest acceptable reporting interval: a fleet
	// reporting faster multiplies the control plane's write rate and shortens
	// the alert windows it evaluates in breach counts.
	MinReportInterval = 5 * time.Second
	// MaxReportInterval is the longest acceptable reporting interval: past five
	// minutes a silent host could not be told from a slow one inside a
	// 90-second liveness threshold.
	MaxReportInterval = 5 * time.Minute
	// MinSpoolMaxBytes stops a typo from disabling spooling altogether.
	MinSpoolMaxBytes = int64(1 << 20)
	// MaxSpoolMaxBytes stops a typo from letting the spool fill a host's disk.
	MaxSpoolMaxBytes = int64(1 << 30)
	// MaxLogSources is the largest number of log_sources one configuration may
	// carry. The tailer holds one reader goroutine and one open file per log
	// source, and the agent's goroutine count is bounded by design, so an
	// unbounded list would let a config.sync push multiply both without limit.
	// The cap applies to startup YAML and to a pushed list alike.
	MaxLogSources = 128
	// MaxServiceChecks is the largest number of service_checks one
	// configuration may carry. Every check costs one probe on each report
	// cycle, so a list without a ceiling would let a config.sync push fan out an
	// unbounded number of simultaneous dials and requests on the host. The cap
	// applies to startup YAML and to a pushed list alike.
	MaxServiceChecks = 128
	// EffectiveConfigFileName is the file inside state_dir that a config.sync
	// push is persisted to.
	EffectiveConfigFileName = "config.effective.json"
)

// ulidPattern is the host identity the control plane issues and the hosts table
// enforces: a 26-character ULID in Crockford base32, which is digits and A-Z
// without I, L, O and U. deploy/agent/install.sh refuses any other form at
// install time; Config.Validate enforces the same pattern at startup, so a
// hand-edited agent.yaml with a mistyped or control-character host_id fails as a
// named configuration error instead of starting a loop against a permanent 401.
var ulidPattern = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`)

// Sentinel errors. Every validation failure in this package wraps
// ErrInvalidConfig, so callers assert the class of failure with errors.Is.
var (
	// ErrInvalidConfig marks a configuration that failed validation.
	ErrInvalidConfig = errors.New("invalid agent configuration")
	// ErrNoEffectiveConfig marks an absent effective configuration file. It is
	// reported together with fs.ErrNotExist.
	ErrNoEffectiveConfig = errors.New("no effective configuration")
)

// Duration is a time.Duration decoded from a Go duration string ("30s", "15m").
// A bare integer is rejected: it would be read as a nanosecond count, so a
// plain time.Duration field would accept `report_interval: 30` as 30 ns
// instead of reporting a configuration error.
type Duration time.Duration

// UnmarshalYAML decodes a duration from a YAML string scalar. Any other node —
// an integer, a boolean, a sequence — is rejected with the offending value in
// the message, because the alternative is a silently wrong interval.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Kind != yaml.ScalarNode || value.ShortTag() != "!!str" {
		return fmt.Errorf("duration must be a Go duration string such as %q, got %s", "30s", describeNode(value))
	}
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalYAML renders the duration in its Go string form ("30s"), so a
// re-marshalled configuration stays readable and decodes back unchanged.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

// Duration returns the underlying time.Duration for consumers that do not know
// this type.
func (d Duration) Duration() time.Duration {
	return time.Duration(d)
}

// describeNode renders a YAML node compactly for an error message: tag and
// value for a scalar, just the tag for anything else.
func describeNode(value *yaml.Node) string {
	if value == nil {
		return "nothing"
	}
	if value.Kind == yaml.ScalarNode {
		return fmt.Sprintf("%s %q", value.ShortTag(), value.Value)
	}
	return value.ShortTag()
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

// Config is the validated agent configuration. A Config is immutable once
// Validate has returned: consumers keep the pointer they were handed, and a
// configuration change arrives as a new *Config from ApplyManaged or ApplySync.
// Only the managed subset carries JSON tags; the remaining keys are host
// administrator configuration and can never be pushed by the control plane.
type Config struct {
	// BackendURL is the control-plane base URL every report, log batch and the
	// control channel go to.
	BackendURL string `yaml:"backend_url"`
	// HostID is the agent's identity, issued once by the control plane.
	HostID string `yaml:"host_id"`
	// TokenFile is the path of the per-host agent token.
	TokenFile string `yaml:"token_file"`
	// ReportInterval is how often the agent sends a report.
	ReportInterval Duration `yaml:"report_interval"`
	// StateDir holds the spool, the tailer positions and the effective
	// configuration file.
	StateDir string `yaml:"state_dir"`
	// SpoolMaxBytes caps the on-disk report spool.
	SpoolMaxBytes int64 `yaml:"spool_max_bytes"`
	// LogSources are the log files the tailer may follow.
	LogSources []LogSource `yaml:"log_sources"`
	// DeploymentTargets are the git checkouts and restart actions a deploy or
	// rollback may use.
	DeploymentTargets []DeploymentTarget `yaml:"deployment_targets"`
	// ServiceChecks are the administrator-defined health checks.
	ServiceChecks []ServiceCheck `yaml:"service_checks"`
	// PTY bounds interactive terminal sessions.
	PTY PTY `yaml:"pty"`
	// Docker carries the container daemon socket and the pull restrictions.
	Docker Docker `yaml:"docker"`
	// Synthetic replaces the four metric families with a deterministic playback
	// when set. It is used by acceptance runs only; nil means real collection.
	Synthetic *Synthetic `yaml:"synthetic"`

	// anchors are the log roots the local YAML file granted. They are recorded
	// when the file is loaded and are the only authority a config.sync push
	// draws on; see ApplyManaged.
	anchors []string
	// deploymentAnchors are the deployable paths the local YAML file granted:
	// every local deployment target's repo_path and its non-empty compose_file.
	// They are recorded once, beside the log roots, so a config.sync push may
	// narrow the targets the host deploys but never widen them — a pushed
	// repo_path or compose_file outside these is refused before git or docker
	// compose runs against it (AAP §0.4.3).
	deploymentAnchors []string
}

// LogSource is one log file the agent may follow. It carries JSON tags because
// the control plane manages the list through config.sync.
type LogSource struct {
	// ID is the numeric log_sources.id the control plane issued for this source,
	// in decimal: the value config.sync pushes and the YAML id an operator
	// writes. It identifies the source in the host inventory, and the tailer
	// ships it as the integer source_id of a log batch, so it must be a positive
	// decimal integer for the control plane to attribute lines to the source.
	ID string `yaml:"id" json:"id"`
	// Path is the file to follow; it must lie inside one of AllowedRoots.
	Path string `yaml:"path" json:"path"`
	// AllowedRoots are the directories this source is permitted to read from.
	AllowedRoots []string `yaml:"allowed_roots" json:"allowed_roots"`
}

// DeploymentTarget is one deployable checkout and the action that restarts what
// it serves. These fields are the only source of the argv the deploy runner
// builds, so a request can never supply them.
type DeploymentTarget struct {
	// ID identifies the target in the API and in deployment records.
	ID string `yaml:"id" json:"id"`
	// RepoPath is the absolute path of the git checkout on the host.
	RepoPath string `yaml:"repo_path" json:"repo_path"`
	// Remote is the git remote to fetch from, usually "origin".
	Remote string `yaml:"remote" json:"remote"`
	// Branch is the branch to deploy.
	Branch string `yaml:"branch" json:"branch"`
	// ServiceKind selects the restart mechanism: "systemd" or "compose".
	ServiceKind string `yaml:"service_kind" json:"service_kind"`
	// ServiceName is the systemd unit or the compose service to restart.
	ServiceName string `yaml:"service_name" json:"service_name"`
	// ComposeFile is the compose file a "compose" target restarts; required and
	// absolute for that kind.
	ComposeFile string `yaml:"compose_file" json:"compose_file"`
}

// ServiceCheck is an administrator-defined health check that supplements the
// automatic service discovery.
type ServiceCheck struct {
	// ID identifies the check; Name is used when ID is empty.
	ID string `yaml:"id" json:"id"`
	// Name is a human-readable label for the check.
	Name string `yaml:"name" json:"name"`
	// Kind is "tcp", "http" or "process".
	Kind string `yaml:"kind" json:"kind"`
	// Target is the host (tcp, http) or the process name (process).
	Target string `yaml:"target" json:"target"`
	// Port is the port a "tcp" check dials.
	Port int `yaml:"port" json:"port"`
	// Path is the request path an "http" check requests.
	Path string `yaml:"path" json:"path"`
	// IntervalSeconds is how often the check runs; 0 means every report.
	IntervalSeconds int `yaml:"interval_seconds" json:"interval_seconds"`
}

// PTY bounds interactive terminal sessions on the host.
type PTY struct {
	// Shell is the absolute path of the shell a session spawns.
	Shell string `yaml:"shell"`
	// IdleTimeout closes a session that has been idle for this long.
	IdleTimeout Duration `yaml:"idle_timeout"`
	// MaxSessions is the number of concurrent sessions the host allows.
	MaxSessions int `yaml:"max_sessions"`
}

// Docker carries the daemon socket and the restrictions on what may be pulled
// or listed. It is the configuration source for the allowlist internal/docker
// enforces.
type Docker struct {
	// SocketPath is the Docker daemon socket.
	SocketPath string `yaml:"socket_path"`
	// RegistryAllowlist is the set of registries an image may be pulled from.
	// Each entry is a bare registry host with no scheme, no path and no port,
	// because the image-reference pattern admits ':' only as the tag
	// separator, so a reference could never name a registry carrying one.
	RegistryAllowlist []string `yaml:"registry_allowlist"`
	// ImageAllowlist is a list of regexes narrowing what may be pulled from an
	// allowed registry; empty means any reference that passes the reference
	// pattern.
	ImageAllowlist []string `yaml:"image_allowlist"`
	// ContainerLabelFilter narrows the container inventory to containers
	// carrying these labels ("k=v,k2=v2"); empty means the whole daemon.
	ContainerLabelFilter string `yaml:"container_label_filter"`

	// compiledImages caches the result of compiling ImageAllowlist during
	// Validate, so Allowlist does not recompile a regexp on every call.
	compiledImages []*regexp.Regexp
}

// Synthetic drives the deterministic metric playback used by acceptance runs.
// Its presence enables it, which is why the field is a pointer.
type Synthetic struct {
	// Scenario is the path of a scenario file that defines the playback.
	Scenario string `yaml:"scenario"`
	// Seed fixes the playback; 0 means the scenario file's own seed.
	Seed int64 `yaml:"seed"`
}

// SyncPayload is the managed subset the control plane may push and the shape
// persisted in <state_dir>/config.effective.json. The effective file therefore
// holds configuration only: never a token, never the backend URL, never a host
// identity.
type SyncPayload struct {
	// LogSources replaces the configured log sources wholesale.
	LogSources []LogSource `json:"log_sources"`
	// DeploymentTargets replaces the configured deployment targets wholesale.
	DeploymentTargets []DeploymentTarget `json:"deployment_targets"`
	// ServiceChecks replaces the configured service checks wholesale.
	ServiceChecks []ServiceCheck `json:"service_checks"`
}

// The three managed lists a config.sync push carries, named the way the push
// names them. A Rejection names one of these so the control plane can attribute
// a refusal to the list it came from.
const (
	// ListLogSources is the pushed log_sources list.
	ListLogSources = "log_sources"
	// ListDeploymentTargets is the pushed deployment_targets list.
	ListDeploymentTargets = "deployment_targets"
	// ListServiceChecks is the pushed service_checks list.
	ListServiceChecks = "service_checks"
)

// Rejection names one entry of a config.sync push the agent refused, so the
// control plane can show which stored configuration the host did not accept
// instead of treating a refused push as one it has not read yet (AAP §0.14.1).
// The agent admits the entries around it: one refused path never wedges the
// rest of a push.
type Rejection struct {
	// List is the pushed list the refused entry came from: one of
	// ListLogSources, ListDeploymentTargets or ListServiceChecks.
	List string `json:"list"`
	// Index is the entry's position in the pushed list, counting from zero.
	Index int `json:"index"`
	// ID is the entry's own id as the push named it, empty when the push left
	// it empty.
	ID string `json:"id"`
	// Reason is the agent's own refusal message, without the ErrInvalidConfig
	// sentinel prefix, for example: `log_sources[2].path "/etc/passwd" is
	// outside the locally granted roots [/var/log/fleetview]`.
	Reason string `json:"reason"`
}

// rawConfig mirrors Config for decoding, with the fields whose interval and
// session limits are bounded taken as raw YAML nodes. Two reasons: yaml.v3
// drops the struct field name from an error returned by a custom
// UnmarshalYAML, and it cannot tell a key written as zero from a key that was
// never written. Decoding the nodes here names the offending field and rejects
// a written zero instead of silently defaulting it. The yaml tags must stay
// identical to Config's: KnownFields rejects unknown keys, so a divergence
// between the two would reject valid files.
type rawConfig struct {
	BackendURL        string             `yaml:"backend_url"`
	HostID            string             `yaml:"host_id"`
	TokenFile         string             `yaml:"token_file"`
	ReportInterval    yaml.Node          `yaml:"report_interval"`
	StateDir          string             `yaml:"state_dir"`
	SpoolMaxBytes     int64              `yaml:"spool_max_bytes"`
	LogSources        []LogSource        `yaml:"log_sources"`
	DeploymentTargets []DeploymentTarget `yaml:"deployment_targets"`
	ServiceChecks     []ServiceCheck     `yaml:"service_checks"`
	PTY               rawPTY             `yaml:"pty"`
	Docker            Docker             `yaml:"docker"`
	Synthetic         *Synthetic         `yaml:"synthetic"`
}

// rawPTY mirrors PTY for decoding; see rawConfig.
type rawPTY struct {
	Shell       string    `yaml:"shell"`
	IdleTimeout yaml.Node `yaml:"idle_timeout"`
	MaxSessions yaml.Node `yaml:"max_sessions"`
}

// ---------------------------------------------------------------------------
// Load
// ---------------------------------------------------------------------------

// Load reads and validates the agent configuration file at path. The file must
// hold exactly one YAML document, every key in it must be declared by Config
// (an unknown key is an error, not a warning), and the returned *Config is
// usable only if Validate succeeded — a configuration that fails validation is
// never returned.
//
// Load touches nothing else: it does not open TokenFile, create StateDir, read
// the environment or consult argv, and it does not read the effective
// configuration file. Startup order belongs to the caller: Load, then
// LoadEffective, then ApplyManaged.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("load agent config %s: %w", path, err)
	}
	defer f.Close()

	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)

	var raw rawConfig
	if err := dec.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("load agent config %s: %w: file is empty", path, ErrInvalidConfig)
		}
		return nil, fmt.Errorf("load agent config %s: %w: %w", path, ErrInvalidConfig, err)
	}

	// A second document is silently ignored by yaml.v3, which would leave half
	// the file unread and unvalidated. Refuse it instead.
	var trailing yaml.Node
	switch err := dec.Decode(&trailing); {
	case errors.Is(err, io.EOF):
	case err == nil:
		return nil, fmt.Errorf("load agent config %s: %w: trailing second YAML document is not supported", path, ErrInvalidConfig)
	default:
		return nil, fmt.Errorf("load agent config %s: %w: %w", path, ErrInvalidConfig, err)
	}

	cfg, err := raw.config()
	if err != nil {
		return nil, fmt.Errorf("load agent config %s: %w", path, err)
	}
	applyDefaults(cfg)
	cfg.trustAnchors()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("load agent config %s: %w", path, err)
	}
	return cfg, nil
}

// config converts a decoded rawConfig into a Config, decoding the duration
// nodes with the field name in any error message.
func (r *rawConfig) config() (*Config, error) {
	cfg := &Config{
		BackendURL:        r.BackendURL,
		HostID:            r.HostID,
		TokenFile:         r.TokenFile,
		StateDir:          r.StateDir,
		SpoolMaxBytes:     r.SpoolMaxBytes,
		LogSources:        r.LogSources,
		DeploymentTargets: r.DeploymentTargets,
		ServiceChecks:     r.ServiceChecks,
		PTY:               PTY{Shell: r.PTY.Shell},
		Docker:            r.Docker,
		Synthetic:         r.Synthetic,
	}

	// A key that is written must state a usable value: the defaults fill keys
	// that are absent, so a written zero is a mistake and is refused here
	// rather than quietly replaced by the default.
	if nodeSet(r.ReportInterval) {
		if err := r.ReportInterval.Decode(&cfg.ReportInterval); err != nil {
			return nil, fmt.Errorf("%w: report_interval: %w", ErrInvalidConfig, err)
		}
		if d := cfg.ReportInterval.Duration(); d <= 0 {
			return nil, invalidf("report_interval %s is outside the allowed range %s to %s", d, MinReportInterval, MaxReportInterval)
		}
	}
	if nodeSet(r.PTY.IdleTimeout) {
		if err := r.PTY.IdleTimeout.Decode(&cfg.PTY.IdleTimeout); err != nil {
			return nil, fmt.Errorf("%w: pty.idle_timeout: %w", ErrInvalidConfig, err)
		}
		if d := cfg.PTY.IdleTimeout.Duration(); d <= 0 {
			return nil, invalidf("pty.idle_timeout %s must be greater than zero", d)
		}
	}
	if nodeSet(r.PTY.MaxSessions) {
		if err := r.PTY.MaxSessions.Decode(&cfg.PTY.MaxSessions); err != nil {
			return nil, fmt.Errorf("%w: pty.max_sessions: %w", ErrInvalidConfig, err)
		}
		if cfg.PTY.MaxSessions < 1 {
			return nil, invalidf("pty.max_sessions %d must be at least 1", cfg.PTY.MaxSessions)
		}
	}
	return cfg, nil
}

// nodeSet reports whether a decoded YAML key carried a value: a missing key
// leaves the node zero, and a key written with no value decodes as null, which
// is treated the same as absent.
func nodeSet(n yaml.Node) bool {
	return n.Kind != 0 && n.ShortTag() != "!!null"
}

// ---------------------------------------------------------------------------
// Defaults
// ---------------------------------------------------------------------------

// applyDefaults fills every unset field. It runs in both Load and Validate, so
// a Config built in code cannot leak a zero interval, a zero spool cap or a
// zero session cap. Defaults apply per field, never per block: a docker block
// that sets only container_label_filter still gets the default socket path and
// registry allowlist.
func applyDefaults(c *Config) {
	if c.TokenFile == "" {
		c.TokenFile = DefaultTokenFile
	}
	if c.ReportInterval == 0 {
		c.ReportInterval = Duration(DefaultReportInterval)
	}
	if c.StateDir == "" {
		c.StateDir = DefaultStateDir
	}
	if c.SpoolMaxBytes == 0 {
		c.SpoolMaxBytes = DefaultSpoolMaxBytes
	}
	if c.PTY.Shell == "" {
		c.PTY.Shell = DefaultPTYShell
	}
	if c.PTY.IdleTimeout == 0 {
		c.PTY.IdleTimeout = Duration(DefaultPTYIdleTimeout)
	}
	if c.PTY.MaxSessions == 0 {
		c.PTY.MaxSessions = DefaultPTYMaxSessions
	}
	if c.Docker.SocketPath == "" {
		c.Docker.SocketPath = DefaultDockerSocketPath
	}
	if len(c.Docker.RegistryAllowlist) == 0 {
		c.Docker.RegistryAllowlist = []string{DefaultRegistry}
	}
}

// trustAnchors records what the local YAML file granted: the log roots of its
// log sources and the deployable paths of its deployment targets. A config.sync
// push may narrow what this host reads and deploys but never widen it, so both
// anchor sets are captured once and never recomputed: recomputing them on a
// merged config would adopt the pushed paths as the host's own authority.
func (c *Config) trustAnchors() {
	if c.anchors == nil {
		c.anchors = anchorsFrom(c.LogSources)
	}
	if c.deploymentAnchors == nil {
		c.deploymentAnchors = deploymentAnchorsFrom(c.DeploymentTargets)
	}
}

// anchorsFrom collects the roots granted by a set of log sources. The result
// is non-nil even when no root was granted, because an empty anchor set is the
// grant of nothing — it must reject every pushed source rather than fall back
// to recomputing anchors from the push.
func anchorsFrom(sources []LogSource) []string {
	anchors := make([]string, 0, len(sources))
	for _, s := range sources {
		anchors = append(anchors, s.AllowedRoots...)
	}
	return anchors
}

// deploymentAnchorsFrom collects the deployable paths granted by a set of
// deployment targets: each target's repository path and, when it names one, its
// compose file. The result is non-nil even when no target was granted, for the
// same reason anchorsFrom's is: a host that configured no deployment target
// grants no deployable path and must refuse every pushed target rather than
// fall back to anchoring a push against itself.
func deploymentAnchorsFrom(targets []DeploymentTarget) []string {
	anchors := make([]string, 0, len(targets)*2)
	for _, t := range targets {
		anchors = append(anchors, t.RepoPath)
		if t.ComposeFile != "" {
			anchors = append(anchors, t.ComposeFile)
		}
	}
	return anchors
}

// ---------------------------------------------------------------------------
// Validate
// ---------------------------------------------------------------------------

// Validate applies defaults to any unset field and checks the whole
// configuration, returning the first problem it finds. Every error wraps
// ErrInvalidConfig and names the offending field, indexing list entries. It
// returns nil for a usable configuration and never panics.
//
// Validate is idempotent: a second call on the same Config changes nothing.
func (c *Config) Validate() error {
	if c == nil {
		return invalidf("config must not be nil")
	}
	applyDefaults(c)

	if err := validateBackendURL(c.BackendURL); err != nil {
		return err
	}
	if c.HostID == "" {
		return invalidf("host_id must not be empty")
	}
	if !ulidPattern.MatchString(c.HostID) {
		// The value is quoted with %q so a control character cannot break the
		// single-line log record the startup failure is printed as.
		return invalidf("host_id %q must be the 26-character ULID the control plane issued: digits and A-Z without I, L, O and U", c.HostID)
	}
	c.trustAnchors()
	if !filepath.IsAbs(c.TokenFile) {
		return invalidf("token_file %q must be an absolute path", c.TokenFile)
	}
	if !filepath.IsAbs(c.StateDir) {
		return invalidf("state_dir %q must be an absolute path", c.StateDir)
	}
	if d := c.ReportInterval.Duration(); d < MinReportInterval || d > MaxReportInterval {
		return invalidf("report_interval %s is outside the allowed range %s to %s", d, MinReportInterval, MaxReportInterval)
	}
	if c.SpoolMaxBytes < MinSpoolMaxBytes || c.SpoolMaxBytes > MaxSpoolMaxBytes {
		return invalidf("spool_max_bytes %d is outside the allowed range %d to %d", c.SpoolMaxBytes, MinSpoolMaxBytes, MaxSpoolMaxBytes)
	}
	if err := validateLogSources(c.LogSources); err != nil {
		return err
	}
	if err := validateDeploymentTargets(c.DeploymentTargets); err != nil {
		return err
	}
	if err := validateServiceChecks(c.ServiceChecks); err != nil {
		return err
	}
	if err := c.validateDocker(); err != nil {
		return err
	}
	if err := validatePTY(c.PTY); err != nil {
		return err
	}
	if err := validateSynthetic(c.Synthetic); err != nil {
		return err
	}
	return nil
}

// validateBackendURL checks that the backend URL is an absolute http or https
// URL with a host and no credentials. Credentials in the URL would be copied
// into log lines and error messages, so they are refused outright; the value is
// quoted through url.Redacted so the password never reaches the message.
func validateBackendURL(raw string) error {
	if raw == "" {
		return invalidf("backend_url must not be empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		// url.Error carries the whole URL, which may contain a password, so
		// only the inner reason is reported.
		reason := err.Error()
		var uerr *url.Error
		if errors.As(err, &uerr) && uerr.Err != nil {
			reason = uerr.Err.Error()
		}
		return invalidf("backend_url is not a valid URL: %s", reason)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return invalidf("backend_url %q must be an absolute http or https URL", u.Redacted())
	}
	if u.Host == "" {
		return invalidf("backend_url %q must include a host", u.Redacted())
	}
	if u.User != nil {
		return invalidf("backend_url %q must not carry credentials", u.Redacted())
	}
	return nil
}

// validateLogSources checks identity, absolute paths and containment.
//
// The containment check is deliberately repeated at read time through
// ResolveLogPath by every consumer that opens a log source (the tailer and the
// logs backfill handler): the agent must refuse an out-of-root read even if the
// path was configured and has since been swapped for a symlink, and a check that
// runs only once at startup is one edit away from being bypassed.
func validateLogSources(sources []LogSource) error {
	// Checked before any entry is examined: an oversized list is refused whole,
	// so a push cannot fan out more tailer readers than the cap allows.
	if len(sources) > MaxLogSources {
		return invalidf("log_sources must not carry more than %d entries, got %d", MaxLogSources, len(sources))
	}
	seen := make(map[string]int, len(sources))
	for i, s := range sources {
		if err := validateLogSourceEntry(i, s, seen); err != nil {
			return err
		}
		seen[s.ID] = i
	}
	return nil
}

// validateLogSourceEntry applies the per-entry rules to one log source: its
// identity, non-empty and unique among the entries already accepted, and its
// path against its own allowed_roots. A config.sync push runs the same rules
// entry by entry through admitLogSources, so a stored list and a pushed list
// are judged alike; only the anchor rule is added on the push path. The caller
// records the accepted id in seen, so an entry that fails here never claims its
// id against a later one.
func validateLogSourceEntry(i int, s LogSource, seen map[string]int) error {
	if s.ID == "" {
		return invalidf("log_sources[%d].id must not be empty", i)
	}
	if first, dup := seen[s.ID]; dup {
		return invalidf("log_sources[%d].id %q is already used by log_sources[%d]", i, s.ID, first)
	}
	return validateLogSourcePaths(i, s)
}

// validateLogSourcePaths checks one log source's path against its own roots,
// and — when the path already exists — against the filesystem the agent runs
// on.
//
// Containment says where a path lands and nothing about what sits there, and
// the control plane cannot stat the host (AAP §0.4.3): a path naming a
// directory strictly below its root would otherwise pass here, be pushed and be
// applied, and the tailer could only refuse it later at open time with no
// rejection for the operator to see. The same entry rules serve the local
// agent.yaml (through Validate) and a pushed list (through admitLogSources), so
// refusing it here covers both. A path that does not exist yet stays valid: a
// source may be configured before the file it follows appears.
func validateLogSourcePaths(i int, s LogSource) error {
	if !filepath.IsAbs(s.Path) {
		return invalidf("log_sources[%d].path %q must be an absolute path", i, s.Path)
	}
	if hasDotDotElement(s.Path) {
		return invalidf("log_sources[%d].path %q must not contain a %q element", i, s.Path, "..")
	}
	if len(s.AllowedRoots) == 0 {
		return invalidf("log_sources[%d].allowed_roots must not be empty", i)
	}
	roots := make([]string, 0, len(s.AllowedRoots))
	for j, root := range s.AllowedRoots {
		if !filepath.IsAbs(root) {
			return invalidf("log_sources[%d].allowed_roots[%d] %q must be an absolute path", i, j, root)
		}
		if hasDotDotElement(root) {
			return invalidf("log_sources[%d].allowed_roots[%d] %q must not contain a %q element", i, j, root, "..")
		}
		roots = append(roots, filepath.Clean(root))
	}
	inside, err := withinAnyRoot(roots, filepath.Clean(s.Path))
	if err != nil {
		return invalidf("log_sources[%d].path %q cannot be resolved against its allowed_roots %v: %v", i, s.Path, s.AllowedRoots, err)
	}
	if !inside {
		return invalidf("log_sources[%d].path %q is outside its allowed_roots %v", i, s.Path, s.AllowedRoots)
	}
	if info, err := os.Stat(filepath.Clean(s.Path)); err == nil && !info.Mode().IsRegular() {
		return invalidf("log_sources[%d].path %q is not a regular file (mode %s)", i, s.Path, info.Mode())
	}
	return nil
}

// ResolveLogPath resolves one log source path to the canonical path that may
// be opened: symlinks on the path and on its allowed roots are followed and the
// resolved path is re-checked against the resolved roots. Validation and the
// tailer share this one gate so that a symlink planted or swapped in after a
// configuration passed Validate cannot be followed at open time: the check has
// to run again on the path the tailer is about to open, which is why its
// consumer calls this instead of opening the configured spelling directly
// (AAP §0.4.3: only paths under the configured allowed_roots are opened).
//
// It applies the same rules as validation — the path must be absolute and free
// of ".." elements, the root list must not be empty, and every root must be
// absolute and free of ".." elements. On success it returns the resolved path,
// which is what the caller must pass to os.Open; the configuration's original
// spelling must never be opened instead. Every failure wraps ErrInvalidConfig.
func ResolveLogPath(path string, allowedRoots []string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", invalidf("log path %q must be an absolute path", path)
	}
	if hasDotDotElement(path) {
		return "", invalidf("log path %q must not contain a %q element", path, "..")
	}
	if len(allowedRoots) == 0 {
		return "", invalidf("log path %q has no allowed_roots to check it against", path)
	}
	roots := make([]string, 0, len(allowedRoots))
	for j, root := range allowedRoots {
		if !filepath.IsAbs(root) {
			return "", invalidf("log allowed_roots[%d] %q must be an absolute path", j, root)
		}
		if hasDotDotElement(root) {
			return "", invalidf("log allowed_roots[%d] %q must not contain a %q element", j, root, "..")
		}
		roots = append(roots, root)
	}
	resolvedPath, err := resolveSymlinks(path)
	if err != nil {
		return "", invalidf("log path %q cannot be resolved: %v", path, err)
	}
	for j, root := range roots {
		resolvedRoot, err := resolveSymlinks(root)
		if err != nil {
			return "", invalidf("log allowed_roots[%d] %q cannot be resolved: %v", j, root, err)
		}
		if withinResolvedRoot(resolvedRoot, resolvedPath) {
			return resolvedPath, nil
		}
	}
	return "", invalidf("log path %q is outside its allowed_roots %v", path, allowedRoots)
}

// validateDeploymentTargets checks the deployable checkouts. These fields are
// the only source of the argv the deploy runner builds — repository path,
// remote, branch, unit or compose service — so a request can never supply them.
func validateDeploymentTargets(targets []DeploymentTarget) error {
	seen := make(map[string]int, len(targets))
	for i, t := range targets {
		if err := validateDeploymentTargetEntry(i, t, seen); err != nil {
			return err
		}
		seen[t.ID] = i
	}
	return nil
}

// validateDeploymentTargetEntry applies the per-entry rules to one deployment
// target: its identity, the absolute repository path, the remote, branch,
// restart kind and name, and the compose file a compose target requires. A
// config.sync push runs the same rules entry by entry through
// admitDeploymentTargets, which adds the anchor rule on top.
func validateDeploymentTargetEntry(i int, t DeploymentTarget, seen map[string]int) error {
	if t.ID == "" {
		return invalidf("deployment_targets[%d].id must not be empty", i)
	}
	if first, dup := seen[t.ID]; dup {
		return invalidf("deployment_targets[%d].id %q is already used by deployment_targets[%d]", i, t.ID, first)
	}
	if !filepath.IsAbs(t.RepoPath) {
		return invalidf("deployment_targets[%d].repo_path %q must be an absolute path", i, t.RepoPath)
	}
	if t.Remote == "" {
		return invalidf("deployment_targets[%d].remote must not be empty", i)
	}
	if t.Branch == "" {
		return invalidf("deployment_targets[%d].branch must not be empty", i)
	}
	switch t.ServiceKind {
	case "systemd", "compose":
	default:
		return invalidf("deployment_targets[%d].service_kind %q must be %q or %q", i, t.ServiceKind, "systemd", "compose")
	}
	if t.ServiceName == "" {
		return invalidf("deployment_targets[%d].service_name must not be empty", i)
	}
	if t.ServiceKind == "compose" {
		if t.ComposeFile == "" {
			return invalidf("deployment_targets[%d].compose_file must not be empty for a compose target", i)
		}
		if !filepath.IsAbs(t.ComposeFile) {
			return invalidf("deployment_targets[%d].compose_file %q must be an absolute path", i, t.ComposeFile)
		}
	}
	return nil
}

// validateServiceChecks checks the administrator-defined health checks. A check
// is identified by its ID, falling back to its name, so either one alone is
// enough and the pair must still be unique across the list.
func validateServiceChecks(checks []ServiceCheck) error {
	// Checked before any entry is examined: an oversized list is refused whole,
	// so a push cannot fan out more probes per report cycle than the cap allows.
	if len(checks) > MaxServiceChecks {
		return invalidf("service_checks must not carry more than %d entries, got %d", MaxServiceChecks, len(checks))
	}
	seen := make(map[string]int, len(checks))
	for i, s := range checks {
		if err := validateServiceCheckEntry(i, s, seen); err != nil {
			return err
		}
		seen[serviceCheckKey(s)] = i
	}
	return nil
}

// serviceCheckKey is the identity a check is known by: its id, falling back to
// its name, so either one alone is enough and the pair must still be unique
// across the list.
func serviceCheckKey(s ServiceCheck) string {
	if s.ID != "" {
		return s.ID
	}
	return s.Name
}

// validateServiceCheckEntry applies the per-entry rules to one health check:
// its identity, the kind vocabulary, a non-empty target, the port rules the
// kind implies and the interval bound. A config.sync push runs the same rules
// entry by entry through admitServiceChecks.
func validateServiceCheckEntry(i int, s ServiceCheck, seen map[string]int) error {
	key := serviceCheckKey(s)
	if key == "" {
		return invalidf("service_checks[%d].id must not be empty", i)
	}
	if first, dup := seen[key]; dup {
		return invalidf("service_checks[%d].id %q is already used by service_checks[%d]", i, key, first)
	}
	switch s.Kind {
	case "tcp", "http", "process":
	default:
		return invalidf("service_checks[%d].kind %q must be one of %q, %q or %q", i, s.Kind, "tcp", "http", "process")
	}
	if s.Target == "" {
		return invalidf("service_checks[%d].target must not be empty", i)
	}
	if s.Kind == "tcp" && (s.Port < 1 || s.Port > 65535) {
		return invalidf("service_checks[%d].port %d must be between 1 and 65535 for a tcp check", i, s.Port)
	}
	if s.Port < 0 || s.Port > 65535 {
		return invalidf("service_checks[%d].port %d must be between 0 and 65535", i, s.Port)
	}
	if s.IntervalSeconds < 0 || s.IntervalSeconds > 3600 {
		return invalidf("service_checks[%d].interval_seconds %d must be between 0 and 3600", i, s.IntervalSeconds)
	}
	return nil
}

// validateDocker checks the daemon socket, the registry and image allowlists
// and the label filter. It compiles the image allowlist and caches the result
// on the config so Allowlist can hand internal/docker ready-made expressions.
func (c *Config) validateDocker() error {
	if !filepath.IsAbs(c.Docker.SocketPath) {
		return invalidf("docker.socket_path %q must be an absolute path", c.Docker.SocketPath)
	}
	for i, registry := range c.Docker.RegistryAllowlist {
		if registry == "" {
			return invalidf("docker.registry_allowlist[%d] must not be empty", i)
		}
		if strings.Contains(registry, "://") {
			return invalidf("docker.registry_allowlist[%d] %q must be a bare registry host without a scheme", i, registry)
		}
		if strings.Contains(registry, "/") {
			return invalidf("docker.registry_allowlist[%d] %q must be a bare registry host without a path", i, registry)
		}
		if strings.Contains(registry, ":") {
			return invalidf("docker.registry_allowlist[%d] %q must be a bare registry host "+
				"without a port: the image-reference pattern admits ':' only as the tag "+
				"separator, so no reference could name this registry", i, registry)
		}
		if strings.ContainsAny(registry, " \t\r\n") {
			return invalidf("docker.registry_allowlist[%d] %q must not contain whitespace", i, registry)
		}
	}
	switch {
	case len(c.Docker.ImageAllowlist) == 0:
		c.Docker.compiledImages = nil
	case len(c.Docker.compiledImages) != len(c.Docker.ImageAllowlist):
		// Compiled once and kept: a second Validate must leave the Config
		// byte-identical, and recompiling would hand out new regexp pointers.
		compiled := make([]*regexp.Regexp, 0, len(c.Docker.ImageAllowlist))
		for i, pattern := range c.Docker.ImageAllowlist {
			re, err := regexp.Compile(pattern)
			if err != nil {
				return invalidf("docker.image_allowlist[%d] %q is not a valid regular expression: %v", i, pattern, err)
			}
			compiled = append(compiled, re)
		}
		c.Docker.compiledImages = compiled
	}
	if _, err := parseLabelFilter(c.Docker.ContainerLabelFilter); err != nil {
		return invalidf("docker.container_label_filter: %v", err)
	}
	return nil
}

// validatePTY checks the terminal shell and its limits. The configured session
// cap is enforced at open time by the channel package; this is the value it
// enforces.
func validatePTY(p PTY) error {
	if !filepath.IsAbs(p.Shell) {
		return invalidf("pty.shell %q must be an absolute path", p.Shell)
	}
	if p.IdleTimeout.Duration() <= 0 {
		return invalidf("pty.idle_timeout %s must be greater than zero", p.IdleTimeout.Duration())
	}
	if p.MaxSessions < 1 {
		return invalidf("pty.max_sessions %d must be at least 1", p.MaxSessions)
	}
	return nil
}

// validateSynthetic checks the optional metric playback block. A seed of 0 is
// valid: it means the scenario file's own seed.
func validateSynthetic(s *Synthetic) error {
	if s == nil {
		return nil
	}
	if s.Scenario == "" {
		return invalidf("synthetic.scenario must not be empty when the synthetic block is present")
	}
	return nil
}

// ---------------------------------------------------------------------------
// config.sync and the effective configuration
// ---------------------------------------------------------------------------

// EffectivePath returns the path of the effective configuration file inside
// stateDir.
func EffectivePath(stateDir string) string {
	return filepath.Join(stateDir, EffectiveConfigFileName)
}

// LoadEffective reads the effective configuration persisted by a previous
// config.sync push. Unknown fields are ignored here, where ApplySync refuses
// them on a push: the file is local state a later agent version may have
// written, and an unknown field in it must never stop this agent from starting.
//
// A missing file is reported as ErrNoEffectiveConfig wrapping fs.ErrNotExist;
// a corrupt or unreadable file is reported with its path. The caller must log
// and ignore either error and continue from the YAML configuration: a bad
// effective file must never prevent startup.
func LoadEffective(stateDir string) (SyncPayload, error) {
	path := EffectivePath(stateDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return SyncPayload{}, fmt.Errorf("%w: %w: %s", ErrNoEffectiveConfig, fs.ErrNotExist, path)
		}
		return SyncPayload{}, fmt.Errorf("read effective configuration %s: %w", path, err)
	}
	var p SyncPayload
	if err := json.Unmarshal(data, &p); err != nil {
		return SyncPayload{}, fmt.Errorf("decode effective configuration %s: %w", path, err)
	}
	return p, nil
}

// ApplyManaged admits the managed subset a config.sync frame carries against the
// trust anchors this configuration was loaded with and returns a new *Config
// carrying the entries it admitted, together with a Rejection for every entry it
// refused. Every pushed path — a log source's path and allowed_roots, a
// deployment target's repo_path and compose_file — must sit inside a path the
// local YAML file granted, and every entry must satisfy the same per-entry rules
// Validate applies to a stored list; a push may narrow what this host reads and
// deploys but never widen it, so a compromised control plane cannot turn the
// agent into a file reader for arbitrary paths or run git against an arbitrary
// checkout (AAP §0.4.3).
//
// Admission is per entry: a refused entry is left out of the admitted list and
// reported, and the entries around it still apply, so one un-appliable source
// never wedges every later configuration change for the host. Rejections are
// returned in pushed order within each list. An error is returned only for a nil
// receiver, an unforeseen Validate failure on the admitted result, or the decode
// step of ApplySync — a push whose entries are all refused is not an error, and
// its admitted lists are empty, because a push replaces all three lists
// wholesale.
//
// The receiver is never modified: the report loop and the collectors keep using
// the configuration they hold until the caller adopts the returned one. Nothing
// is persisted here — ApplySync persists.
func (c *Config) ApplyManaged(p SyncPayload) (*Config, []Rejection, error) {
	if c == nil {
		return nil, nil, invalidf("config must not be nil")
	}
	// A receiver that was never validated still grants exactly what its own
	// local configuration declares; a push is never what defines the anchors.
	anchors := c.anchors
	if anchors == nil {
		anchors = anchorsFrom(c.LogSources)
	}
	deploymentAnchors := c.deploymentAnchors
	if deploymentAnchors == nil {
		deploymentAnchors = deploymentAnchorsFrom(c.DeploymentTargets)
	}

	var rejected []Rejection
	logSources := admitLogSources(anchors, p.LogSources, &rejected)
	deploymentTargets := admitDeploymentTargets(deploymentAnchors, p.DeploymentTargets, &rejected)
	serviceChecks := admitServiceChecks(p.ServiceChecks, &rejected)

	next := *c
	// Both anchor sets are copied onto the adopted configuration before Validate
	// runs: Validate's trustAnchors would otherwise compute the deployment
	// anchors from the pushed list, which would let a push grant itself a path.
	next.anchors = anchors
	next.deploymentAnchors = deploymentAnchors
	next.LogSources = cloneLogSources(logSources)
	next.DeploymentTargets = cloneDeploymentTargets(deploymentTargets)
	next.ServiceChecks = cloneServiceChecks(serviceChecks)
	if err := next.Validate(); err != nil {
		return nil, nil, err
	}
	return &next, rejected, nil
}

// ApplySync decodes a config.sync payload, admits it through ApplyManaged, and
// persists the entries that were admitted to <state_dir>/config.effective.json
// so a restart resumes from them. The decode is strict — see decodeSyncPayload —
// because the payload is the managed configuration object itself: an unknown
// JSON field, such as the wrapper a reshaped push would add, would otherwise be
// ignored and leave a zero-value payload that clears all three managed lists.
// The effective file holds the admitted subset, never the raw pushed payload, so
// a restart cannot resurrect an entry the agent refused. On any error the
// receiver and the effective file are left untouched.
func (c *Config) ApplySync(payload []byte) (*Config, []Rejection, error) {
	if c == nil {
		return nil, nil, invalidf("config must not be nil")
	}
	p, err := decodeSyncPayload(payload)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: decode config.sync payload: %w", ErrInvalidConfig, err)
	}
	next, rejected, err := c.ApplyManaged(p)
	if err != nil {
		return nil, nil, err
	}
	applied := SyncPayload{
		LogSources:        next.LogSources,
		DeploymentTargets: next.DeploymentTargets,
		ServiceChecks:     next.ServiceChecks,
	}
	if err := writeEffective(next.StateDir, applied); err != nil {
		return nil, nil, err
	}
	return next, rejected, nil
}

// decodeSyncPayload decodes a config.sync payload into the managed subset. The
// payload must be exactly one JSON object whose keys are the ones SyncPayload
// declares, at the top level and inside every log source, deployment target and
// service check: an unrecognised key is refused, naming it, rather than
// dropped, because a payload wrapped in an envelope object ({"config": {...}})
// or carrying a renamed list would otherwise decode to whatever part of it
// still matched. A key the control plane adds later is therefore a visible
// rejection until this agent learns it, which is the safe direction: the push
// leaves the host's configuration alone instead of resending an empty one.
func decodeSyncPayload(payload []byte) (SyncPayload, error) {
	trimmed := bytes.TrimSpace(payload)
	// An array, a string, a number, a boolean or a bare null is not the
	// configuration object. encoding/json decodes null into a struct without
	// error and leaves it zero-valued, which would clear every list.
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return SyncPayload{}, errors.New("payload must be a JSON object")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()

	var p SyncPayload
	if err := dec.Decode(&p); err != nil {
		return SyncPayload{}, err
	}
	// A second value or any trailing byte means the payload is not the one
	// object the frame contract states, so it is refused rather than applied.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("unexpected trailing value")
		}
		return SyncPayload{}, fmt.Errorf("trailing data after payload: %w", err)
	}
	return p, nil
}

// admitLogSources applies the anchor rule and the per-entry rules to a pushed
// log-source list and returns the entries this host accepts, appending one
// Rejection per refused entry in pushed order.
//
// A pushed source's path must sit inside a locally granted root, and so must
// every root the push names for itself: without the second half a compromised
// control plane could push allowed_roots: ["/"] and read anything, which would
// make the guard decorative. A host that granted no local root therefore
// accepts no pushed source, which is intended — the host administrator grants
// the roots and the dashboard only chooses among them.
//
// At most MaxLogSources entries are admitted: a pushed list past the cap has its
// further entries refused with a reason naming the ceiling, so one push cannot
// fan out more tailer readers than the configuration file may carry.
func admitLogSources(anchors []string, sources []LogSource, rejected *[]Rejection) []LogSource {
	if sources == nil {
		return nil
	}
	admitted := make([]LogSource, 0, len(sources))
	seen := make(map[string]int, len(sources))
	for i, s := range sources {
		if len(admitted) >= MaxLogSources {
			rejectEntry(rejected, ListLogSources, i, s.ID,
				invalidf("log_sources must not carry more than %d entries, got %d", MaxLogSources, len(sources)))
			continue
		}
		if err := validateManagedLogSourceAnchors(i, s, anchors); err != nil {
			rejectEntry(rejected, ListLogSources, i, s.ID, err)
			continue
		}
		if err := validateLogSourceEntry(i, s, seen); err != nil {
			rejectEntry(rejected, ListLogSources, i, s.ID, err)
			continue
		}
		seen[s.ID] = i
		admitted = append(admitted, s)
	}
	return admitted
}

// validateManagedLogSourceAnchors checks one pushed log source against the
// locally granted log roots: its path, and every root it names for itself.
func validateManagedLogSourceAnchors(i int, s LogSource, anchors []string) error {
	pathField := fmt.Sprintf("log_sources[%d].path", i)
	if err := validatePathWithinAnchors(pathField, s.Path, anchors); err != nil {
		return err
	}
	for j, root := range s.AllowedRoots {
		rootField := fmt.Sprintf("log_sources[%d].allowed_roots[%d]", i, j)
		if err := validatePathWithinAnchors(rootField, root, anchors); err != nil {
			return err
		}
	}
	return nil
}

// validatePathWithinAnchors checks one pushed path against the locally granted
// roots: it must be absolute, free of ".." elements, resolvable and inside at
// least one anchor. field is the pushed member the message names — for example
// "log_sources[2].path" or "deployment_targets[0].compose_file" — so a refusal
// says which entry and which member it refuses.
func validatePathWithinAnchors(field, value string, anchors []string) error {
	if !filepath.IsAbs(value) {
		return invalidf("%s %q must be an absolute path", field, value)
	}
	if hasDotDotElement(value) {
		return invalidf("%s %q must not contain a %q element", field, value, "..")
	}
	inside, err := withinAnyRoot(anchors, value)
	if err != nil {
		return invalidf("%s %q cannot be resolved against the locally granted roots %v: %v", field, value, anchors, err)
	}
	if !inside {
		return invalidf("%s %q is outside the locally granted roots %v", field, value, anchors)
	}
	return nil
}

// admitDeploymentTargets applies the anchor rule and the per-entry rules to a
// pushed deployment-target list and returns the entries this host accepts,
// appending one Rejection per refused entry in pushed order.
//
// A pushed target's repository path and, when it names one, its compose file
// must sit inside a path the local deployment targets granted. That is what
// keeps git and docker compose away from a path the host administrator never
// configured: the pushed list may narrow the deployable paths, never extend
// them (AAP §0.4.3).
func admitDeploymentTargets(
	anchors []string,
	targets []DeploymentTarget,
	rejected *[]Rejection,
) []DeploymentTarget {
	if targets == nil {
		return nil
	}
	admitted := make([]DeploymentTarget, 0, len(targets))
	seen := make(map[string]int, len(targets))
	for i, t := range targets {
		if err := validateManagedDeploymentAnchors(i, t, anchors); err != nil {
			rejectEntry(rejected, ListDeploymentTargets, i, t.ID, err)
			continue
		}
		if err := validateDeploymentTargetEntry(i, t, seen); err != nil {
			rejectEntry(rejected, ListDeploymentTargets, i, t.ID, err)
			continue
		}
		seen[t.ID] = i
		admitted = append(admitted, t)
	}
	return admitted
}

// validateManagedDeploymentAnchors checks one pushed deployment target against
// the locally granted deployable paths: its repository path, and its compose
// file when the push names one. A compose target whose compose_file is empty is
// left to validateDeploymentTargetEntry, which refuses it with the message the
// startup YAML gets.
func validateManagedDeploymentAnchors(i int, t DeploymentTarget, anchors []string) error {
	repoField := fmt.Sprintf("deployment_targets[%d].repo_path", i)
	if err := validatePathWithinAnchors(repoField, t.RepoPath, anchors); err != nil {
		return err
	}
	if t.ComposeFile == "" {
		return nil
	}
	composeField := fmt.Sprintf("deployment_targets[%d].compose_file", i)
	return validatePathWithinAnchors(composeField, t.ComposeFile, anchors)
}

// admitServiceChecks applies the per-entry rules to a pushed service-check list
// and returns the entries this host accepts, appending one Rejection per refused
// entry in pushed order. At most MaxServiceChecks entries are admitted: every
// check costs one probe on each report cycle, so one push cannot fan out more
// probes than the configuration file may carry.
func admitServiceChecks(checks []ServiceCheck, rejected *[]Rejection) []ServiceCheck {
	if checks == nil {
		return nil
	}
	admitted := make([]ServiceCheck, 0, len(checks))
	seen := make(map[string]int, len(checks))
	for i, s := range checks {
		if len(admitted) >= MaxServiceChecks {
			rejectEntry(rejected, ListServiceChecks, i, s.ID,
				invalidf("service_checks must not carry more than %d entries, got %d", MaxServiceChecks, len(checks)))
			continue
		}
		if err := validateServiceCheckEntry(i, s, seen); err != nil {
			rejectEntry(rejected, ListServiceChecks, i, s.ID, err)
			continue
		}
		seen[serviceCheckKey(s)] = i
		admitted = append(admitted, s)
	}
	return admitted
}

// rejectEntry records one refused pushed entry: where it sat in the push, the
// id the push gave it, and the refusal text itself without the ErrInvalidConfig
// sentinel prefix.
func rejectEntry(rejected *[]Rejection, list string, index int, id string, err error) {
	*rejected = append(*rejected, Rejection{
		List:   list,
		Index:  index,
		ID:     id,
		Reason: rejectionReason(err),
	})
}

// rejectionReason renders a validation error as the refusal text a Rejection
// carries: the agent's own message, without the sentinel prefix every
// validation error starts with.
func rejectionReason(err error) string {
	return strings.TrimPrefix(err.Error(), ErrInvalidConfig.Error()+": ")
}

// writeEffective atomically writes the managed subset to the effective file.
// The effective file holds configuration only — never a token, never the
// backend URL — which is why SyncPayload, not Config, is what gets serialised.
func writeEffective(stateDir string, p SyncPayload) error {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return fmt.Errorf("write effective configuration: create state dir %s: %w", stateDir, err)
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return fmt.Errorf("write effective configuration: %w", err)
	}
	data = append(data, '\n')

	// The temporary file lives in the target directory so the rename is on one
	// filesystem and therefore atomic.
	tmp, err := os.CreateTemp(stateDir, EffectiveConfigFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("write effective configuration: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		// A successful rename has already moved the file away, so removing the
		// temporary name afterwards is a no-op on the happy path and the
		// cleanup on every failure path.
		_ = os.Remove(tmpName)
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write effective configuration: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write effective configuration: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write effective configuration: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write effective configuration: %w", err)
	}
	if err := os.Rename(tmpName, EffectivePath(stateDir)); err != nil {
		return fmt.Errorf("write effective configuration: %w", err)
	}
	if err := syncDirectory(stateDir); err != nil {
		return fmt.Errorf("write effective configuration: sync state dir %s: %w", stateDir, err)
	}
	return nil
}

// syncDirectory fsyncs a directory so a rename inside it survives a power cut.
// Without it the rename can be lost and ApplySync would have reported a
// configuration persisted that a crash discards. It mirrors the same helper in
// internal/tailer/positions.go, duplicated rather than imported because
// internal/tailer consumes this package's LogSource and an import would cycle.
func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// cloneLogSources copies a source list so a later change to the payload cannot
// reach a configuration that has already been validated.
func cloneLogSources(in []LogSource) []LogSource {
	if in == nil {
		return nil
	}
	out := make([]LogSource, len(in))
	for i, s := range in {
		out[i] = s
		if s.AllowedRoots != nil {
			roots := make([]string, len(s.AllowedRoots))
			copy(roots, s.AllowedRoots)
			out[i].AllowedRoots = roots
		}
	}
	return out
}

// cloneDeploymentTargets copies a target list; see cloneLogSources.
func cloneDeploymentTargets(in []DeploymentTarget) []DeploymentTarget {
	if in == nil {
		return nil
	}
	out := make([]DeploymentTarget, len(in))
	copy(out, in)
	return out
}

// cloneServiceChecks copies a check list; see cloneLogSources.
func cloneServiceChecks(in []ServiceCheck) []ServiceCheck {
	if in == nil {
		return nil
	}
	out := make([]ServiceCheck, len(in))
	copy(out, in)
	return out
}

// ---------------------------------------------------------------------------
// Helpers for the docker and terminal consumers
// ---------------------------------------------------------------------------

// DockerAllowlist is the immutable input set internal/docker enforces.
type DockerAllowlist struct {
	// SocketPath is the absolute path of the Docker daemon socket.
	SocketPath string
	// Registries are the bare registry hosts an image may be pulled from.
	Registries []string
	// Images are the compiled image-allowlist expressions; empty allows every
	// reference that passes the reference pattern.
	Images []*regexp.Regexp
	// ContainerLabels are the label pairs the inventory is filtered by; empty
	// means the whole daemon.
	ContainerLabels map[string]string
}

// Allowlist returns the validated inputs internal/docker enforces. It returns
// the compiled image expressions Validate already produced, so a regexp is
// compiled once per configuration. internal/docker owns the reference pattern,
// the fixed verb set and the matching logic: this helper only hands over
// validated inputs, so there is exactly one place where a pull restriction can
// be widened.
func (d Docker) Allowlist() (DockerAllowlist, error) {
	out := DockerAllowlist{
		SocketPath:      d.SocketPath,
		Registries:      make([]string, 0, len(d.RegistryAllowlist)),
		ContainerLabels: map[string]string{},
	}
	if out.SocketPath == "" {
		out.SocketPath = DefaultDockerSocketPath
	}
	out.Registries = append(out.Registries, d.RegistryAllowlist...)
	if len(out.Registries) == 0 {
		out.Registries = []string{DefaultRegistry}
	}

	compiled := d.compiledImages
	switch {
	case len(d.ImageAllowlist) == 0:
		compiled = nil
	case len(compiled) != len(d.ImageAllowlist):
		compiled = make([]*regexp.Regexp, 0, len(d.ImageAllowlist))
		for i, pattern := range d.ImageAllowlist {
			re, err := regexp.Compile(pattern)
			if err != nil {
				return DockerAllowlist{}, invalidf("docker.image_allowlist[%d] %q is not a valid regular expression: %v", i, pattern, err)
			}
			compiled = append(compiled, re)
		}
	}
	if compiled != nil {
		images := make([]*regexp.Regexp, len(compiled))
		copy(images, compiled)
		out.Images = images
	}

	labels, err := parseLabelFilter(d.ContainerLabelFilter)
	if err != nil {
		return DockerAllowlist{}, invalidf("docker.container_label_filter: %v", err)
	}
	out.ContainerLabels = labels
	return out, nil
}

// parseLabelFilter parses a Docker label filter ("k=v,k2=v2") into a map. An
// empty filter yields an empty map, meaning the whole daemon. A malformed pair
// is an error rather than being ignored, so a typo cannot widen the filter.
func parseLabelFilter(filter string) (map[string]string, error) {
	labels := make(map[string]string)
	if strings.TrimSpace(filter) == "" {
		return labels, nil
	}
	for i, segment := range strings.Split(filter, ",") {
		segment = strings.TrimSpace(segment)
		key, value, found := strings.Cut(segment, "=")
		if !found {
			return nil, fmt.Errorf("segment %d %q must be a key=value pair", i+1, segment)
		}
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("segment %d %q has an empty key", i+1, segment)
		}
		if strings.ContainsAny(key, " \t\r\n") {
			return nil, fmt.Errorf("segment %d %q has a key containing whitespace", i+1, segment)
		}
		labels[key] = strings.TrimSpace(value)
	}
	return labels, nil
}

// PTYLimits are the session limits internal/channel enforces.
type PTYLimits struct {
	// Shell is the absolute path of the shell a session spawns.
	Shell string
	// IdleTimeout closes a session that has been idle for this long.
	IdleTimeout time.Duration
	// MaxSessions is the number of concurrent sessions the host allows.
	MaxSessions int
}

// Limits returns the PTY limits with defaults applied, so a zero-value PTY can
// never yield a zero session cap or a zero idle timeout.
func (p PTY) Limits() PTYLimits {
	limits := PTYLimits{
		Shell:       p.Shell,
		IdleTimeout: p.IdleTimeout.Duration(),
		MaxSessions: p.MaxSessions,
	}
	if limits.Shell == "" {
		limits.Shell = DefaultPTYShell
	}
	if limits.IdleTimeout <= 0 {
		limits.IdleTimeout = DefaultPTYIdleTimeout
	}
	if limits.MaxSessions < 1 {
		limits.MaxSessions = DefaultPTYMaxSessions
	}
	return limits
}

// ---------------------------------------------------------------------------
// Small shared helpers
// ---------------------------------------------------------------------------

// invalidf builds a validation error naming the offending field and wrapping
// ErrInvalidConfig.
func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidConfig, fmt.Sprintf(format, args...))
}

// hasDotDotElement reports whether path contains a ".." element. Cleaning the
// path would already push a traversal outside its root; refusing it up front
// keeps the error about the configured value rather than the cleaned one.
func hasDotDotElement(path string) bool {
	// The agent runs on Linux only, so "/" is the only separator a configured
	// path can carry.
	parts := strings.FieldsFunc(path, func(r rune) bool { return r == '/' })
	for _, part := range parts {
		if part == ".." {
			return true
		}
	}
	return false
}

// resolveSymlinks returns the canonical form of path: every symlink on it is
// followed, so a symlink inside an allowed root that points outside it resolves
// to the outside target and can no longer pass a containment test written
// against the link's spelling.
//
// A path that does not exist yet is resolved through its longest existing
// ancestor: a log file the tailer has not created yet still resolves through
// the directories it will be opened in, so a symlinked parent that escapes its
// root is caught, and a path under a root that does not exist yet still
// resolves from the ancestor that does. Every other EvalSymlinks failure — a
// symlink loop, a non-directory component, a permission error — is returned
// rather than treated as unresolvable-and-therefore-contained, because
// swallowing it would let a pathological symlink through the gate.
func resolveSymlinks(path string) (string, error) {
	cleaned := filepath.Clean(path)
	resolved, err := filepath.EvalSymlinks(cleaned)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	ancestor := cleaned
	missing := make([]string, 0, 4)
	for {
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			// Reached the filesystem root, which exists: nothing further up
			// can be resolved, so the cleaned path is the best answer.
			return cleaned, nil
		}
		missing = append([]string{filepath.Base(ancestor)}, missing...)
		ancestor = parent
		resolved, err = filepath.EvalSymlinks(ancestor)
		if err == nil {
			return filepath.Join(append([]string{resolved}, missing...)...), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
	}
}

// withinResolvedRoot reports whether an already-resolved path lies inside an
// already-resolved root. The comparison is separator-aware, so /var/log does
// not match /var/logger/x.
func withinResolvedRoot(root, path string) bool {
	if path == root {
		return true
	}
	if root == string(filepath.Separator) {
		// The filesystem root contains everything; concatenating a second
		// separator would make the prefix check compare "//".
		return strings.HasPrefix(path, root)
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}

// withinRoot reports whether path lies inside root once both sides have been
// resolved through any symlinks. Resolving both sides is what stops a symlink
// inside root from granting access to a target outside it; the comparison
// itself is separator-aware, so /var/log does not match /var/logger/x.
func withinRoot(root, path string) (bool, error) {
	resolvedRoot, err := resolveSymlinks(root)
	if err != nil {
		return false, err
	}
	resolvedPath, err := resolveSymlinks(path)
	if err != nil {
		return false, err
	}
	return withinResolvedRoot(resolvedRoot, resolvedPath), nil
}

// withinAnyRoot reports whether path lies inside at least one of roots once
// both sides have been resolved through any symlinks. An empty root list
// admits nothing. A root or path that cannot be resolved is reported as an
// error rather than treated as outside: the caller names the field and the
// reason.
func withinAnyRoot(roots []string, path string) (bool, error) {
	for _, root := range roots {
		inside, err := withinRoot(root, path)
		if err != nil {
			return false, err
		}
		if inside {
			return true, nil
		}
	}
	return false, nil
}
