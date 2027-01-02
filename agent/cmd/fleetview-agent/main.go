// Command fleetview-agent is the Fleetview host agent: one static binary that
// runs on the host it monitors, collects its metrics and inventory, ships them
// to the control plane over HTTPS, tails the host's log files and holds the
// single outbound control channel the dashboard's operator actions travel over
// (AAP §0.4.1–0.4.3, §0.7.1).
//
// The process is the composition root and nothing more. Every mechanism lives in
// its own package: collector (the report's metric families and inventory),
// reporter (the HTTPS transport, the spool and the sequence counter), tailer
// (log following and batch shipping), docker (the daemon's seven allowed verbs),
// channel (the control socket and the operations behind it: docker.*, pty.*,
// deploy.*, logs.read, probe.run, config.sync), synthetic (deterministic metric
// replay for the acceptance stack). main reads the configuration, reads the host
// token, wires those together and runs two loops — the report cycle and the
// control channel — until SIGTERM or SIGINT.
//
// Startup order matters and is the one AAP §0.4.2 states:
//
//  1. Load /etc/fleetview/agent.yaml (strict: an unknown key is an error).
//  2. Read the host token from token_file. It is never logged and never
//     written into a report.
//  3. Reconcile the configuration with the effective configuration a previous
//     config.sync push persisted. Reconciliation runs after the token because
//     the records that path can write name a file under state_dir, whose path
//     can carry the credential, so their path and error attributes take the
//     token scrub. The pushed subset can only narrow what the local file
//     trusts.
//  4. Build the seams that talk to the host — the Docker client, the collector,
//     the log tailer, the PTY manager, the deploy runner — then the router that
//     dispatches the control channel's operations onto them, then the socket
//     client, then the report client.
//  5. Run. The report loop reports immediately and then every report_interval
//     with ±1s of jitter; the channel connects in the background and reconnects
//     for as long as the process lives unless the control plane refuses the
//     token outright.
//
// On SIGTERM the process stops starting new work, lets an in-flight report
// finish inside a ten-second drain, closes the control channel and the tailer
// and exits.
//
// The process installs no runtime memory limit of its own. The 50 MB
// resident-set target is met by GOMEMLIMIT=48MiB, which
// deploy/agent/fleetview-agent.service and agent/Dockerfile set in the
// environment for the Go runtime to read natively; a debug.SetMemoryLimit call
// here would fight it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fleetview/fleetview/agent/internal/channel"
	"github.com/fleetview/fleetview/agent/internal/collector"
	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/reporter"
	"github.com/fleetview/fleetview/agent/internal/synthetic"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

// version is the binary's version. It is stamped at build time:
//
//	go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" ./cmd/fleetview-agent
//
// and reported in the hello frame and in every report, so the fleet view can
// show which build a host runs (AAP §0.4.2).
var version = "dev"

const (
	// defaultConfigPath is where install.sh writes the configuration and what
	// the systemd unit's ExecStart passes (AAP §0.4.2, deploy/agent).
	defaultConfigPath = "/etc/fleetview/agent.yaml"

	// reportJitter bounds the ± spread applied to each report cycle, so a fleet
	// of agents that started together does not arrive in synchronized bursts
	// (AAP §0.4.2: "jitter of ±1s applied to avoid synchronized bursts").
	reportJitter = time.Second

	// shutdownDrain bounds how long a signal waits for work already in flight —
	// the report being sent, a deploy's git command, a terminal's shell — before
	// the process exits. The unit file's TimeoutStopSec leaves room for it.
	shutdownDrain = 10 * time.Second

	// tokenReadLimit bounds the token file read: a token is a short opaque
	// string, and a file this large is a mistaken path rather than a credential.
	tokenReadLimit = 4096
)

func main() {
	// The signal context is installed here rather than inside the loop
	// supervisor so a SIGTERM that arrives during startup — a slow
	// configuration load, the collector's first systemctl probe — is still a
	// clean shutdown, instead of the runtime's default termination, which
	// systemd reports as a signal death rather than the exit 0 a stop asks for.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run is the whole program, with its lifetime context and its streams passed
// in, so a test can drive it without spawning the binary or sending a signal.
//
// The exit-code contract, which deploy/agent/fleetview-agent.service's
// Restart=always policy reads:
//
//	0  a clean shutdown after SIGTERM or SIGINT, or -version
//	1  a startup failure (configuration, token, a collaborator that could not
//	   be built), a credential the control plane refused, or a shutdown that
//	   outlived its drain deadline
//	2  a flag that could not be parsed or that names no accepted value
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("fleetview-agent", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", defaultConfigPath, "path to the agent configuration file")
	showVersion := fs.Bool("version", false, "print the agent version and exit")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn or error")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: fleetview-agent [--config PATH] [--log-level LEVEL] [--version]\n\nOptions:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "fleetview-agent: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stdout, "fleetview-agent %s\n", version)
		return 0
	}

	level, err := parseLogLevel(*logLevel)
	if err != nil {
		fmt.Fprintf(stderr, "fleetview-agent: %v\n", err)
		return 2
	}
	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level})).With(
		slog.String("component", "agent"),
		slog.String("version", version),
	)

	cfg, err := loadConfig(*configPath)
	if err != nil {
		// The configuration is loaded before the token is read, so there is no
		// credential to scrub yet; the rendering still bounds the text, so a file
		// that echoes a long value cannot flood the log (AAP §0.14.1: agent logs
		// are always safe to paste).
		logger.Error("the agent configuration could not be loaded",
			slog.String("path", *configPath),
			slog.String("error", reporter.SafeErrorText("", err)),
		)
		return 1
	}

	token, err := readToken(cfg.TokenFile)
	if err != nil {
		// The path is named, never the value: the token is a credential. The
		// token could not be read, so there is none to scrub from the rendering.
		logger.Error("the agent token could not be read",
			slog.String("path", cfg.TokenFile),
			slog.String("error", reporter.SafeErrorText("", err)),
		)
		return 1
	}

	// The effective configuration a previous config.sync push persisted is
	// reconciled only now, with the token in hand: the records that path can
	// produce name the effective file under state_dir, a path that can carry the
	// credential, so both attributes take the same scrub.
	cfg = adoptEffectiveConfig(cfg, token, logger)

	var synth *synthetic.Source
	if cfg.Synthetic != nil {
		synth, err = synthetic.New(cfg.Synthetic.Scenario, cfg.Synthetic.Seed, time.Now)
		if err != nil {
			logger.Error("the synthetic scenario could not be loaded",
				slog.String("scenario", cfg.Synthetic.Scenario),
				slog.String("error", reporter.SafeErrorText(token, err)),
			)
			return 1
		}
		logger.Info("synthetic metric replay enabled",
			slog.String("scenario", synth.Name()),
			slog.Int("steps", synth.Steps()),
			slog.Int("interval_seconds", synth.IntervalSeconds()),
			slog.Int64("seed", synth.Seed()),
		)
	}

	a, err := newAgent(cfg, token, synth, logger)
	if err != nil {
		// The failure wraps a collaborator's error, which names a path under the
		// state directory — a path that can carry the token — and runs long, so
		// it takes the same bound and redaction as the running agent's error
		// records (AAP §0.14.1: agent logs are always safe to paste).
		logger.Error("the agent could not be started", slog.String("error", reporter.SafeErrorText(token, err)))
		return 1
	}
	return a.runWithContext(ctx)
}

// parseLogLevel maps the flag's spelling onto a slog level.
func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info", "":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("log level %q is not debug, info, warn or error", raw)
	}
}

// loadConfig reads and validates the YAML configuration file the host
// administrator wrote. It parses that file and nothing else: the effective
// configuration a previous config.sync push persisted is reconciled separately,
// by adoptEffectiveConfig, once the token has been read.
func loadConfig(path string) (*config.Config, error) {
	return config.Load(path)
}

// adoptEffectiveConfig reconciles the local configuration with the effective
// configuration a previous config.sync push persisted.
//
// The effective file can only narrow the pushed lists against the local file's
// trust anchors (config.ApplyManaged admits an entry only inside the paths the
// local file grants). An entry it refuses means the persisted file holds
// configuration this agent will not apply, so the whole file is ignored and the
// agent starts from the YAML configuration. A missing effective file is the
// ordinary state of a host that has never been edited; a corrupt one is logged
// and ignored, because a bad state file must never stop the agent from starting.
//
// It runs after readToken because both records it can write name the effective
// file under state_dir, and state_dir's path can carry the agent token: the
// path attribute is scrubbed as well as the error text, so neither can put the
// credential into the journal (AAP §0.14.1: agent logs are always safe to
// paste).
func adoptEffectiveConfig(cfg *config.Config, token string, logger *slog.Logger) *config.Config {
	payload, err := config.LoadEffective(cfg.StateDir)
	if err != nil {
		if !errors.Is(err, config.ErrNoEffectiveConfig) {
			logger.Warn("ignoring an unreadable effective configuration",
				slog.String("path", reporter.RedactToken(token, config.EffectivePath(cfg.StateDir))),
				slog.String("error", reporter.SafeErrorText(token, err)),
			)
		}
		return cfg
	}
	next, rejected, err := cfg.ApplyManaged(payload)
	if err == nil && len(rejected) > 0 {
		// A persisted file one of whose entries the local configuration no
		// longer admits is a file this agent does not accept as a whole: the
		// refusal text is built from the entry reasons, which already name the
		// field and the locally granted paths and carry no payload content.
		reasons := make([]string, 0, len(rejected))
		for _, entry := range rejected {
			reasons = append(reasons, entry.Reason)
		}
		err = errors.New(strings.Join(reasons, "; "))
	}
	if err != nil {
		logger.Warn("ignoring an effective configuration this agent no longer accepts",
			slog.String("path", reporter.RedactToken(token, config.EffectivePath(cfg.StateDir))),
			slog.String("error", reporter.SafeErrorText(token, err)),
		)
		return cfg
	}
	logger.Info("resumed from the persisted effective configuration",
		slog.Int("log_sources", len(next.LogSources)),
		slog.Int("deployment_targets", len(next.DeploymentTargets)),
		slog.Int("service_checks", len(next.ServiceChecks)),
	)
	return next
}

// readToken reads the host's agent token from its file. The file holds the token
// and nothing else; surrounding whitespace from an editor is trimmed, and an
// empty file is an error rather than an empty credential sent to the backend.
//
// The file's mode is part of the contract rather than a hygiene preference: the
// token is the host's whole identity to the control plane, so a group- or
// world-readable token file is refused instead of used (AAP §0.4.2, §0.4.3:
// /etc/fleetview/agent.token at mode 0600). The error names the path and the
// mode and never the bytes, and the check runs before any component is built,
// so a token that cannot be trusted never opens a connection.
func readToken(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open the token file: %w", err)
	}
	defer f.Close()

	// Stat the open descriptor rather than the path, so the mode checked is the
	// mode of the file actually read. A FIFO or a device at the token's path
	// would block or never end the read below, so it is refused outright.
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("inspect the token file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("the token file is not a regular file (mode %s)", info.Mode())
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("the token file has mode %04o and is readable beyond its owner; write it at mode 0600", perm)
	}

	data, err := io.ReadAll(io.LimitReader(f, tokenReadLimit+1))
	if err != nil {
		return "", fmt.Errorf("read the token file: %w", err)
	}
	if len(data) > tokenReadLimit {
		return "", fmt.Errorf("the token file holds more than %d bytes", tokenReadLimit)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.New("the token file is empty")
	}
	return token, nil
}

// ---------------------------------------------------------------------------
// Agent
// ---------------------------------------------------------------------------

// agent owns the running process's collaborators. It exists so the report loop
// and a config.sync push can share them without package-level state.
type agent struct {
	logger *slog.Logger

	interval time.Duration

	reporter *reporter.Reporter
	channel  *channel.Client
	router   *channel.Router
	tailer   *tailer.Tailer

	synth         *synthetic.Source
	playbackStart time.Time

	// lister is the collector's container seam; nil when the Docker client
	// could not be built, which leaves the report's container list empty rather
	// than failing the report.
	lister collector.ContainerLister

	// reportLoopRunning and channelLoopRunning say which supervised loop is
	// still executing, so a drain that outlives its deadline can name what held
	// the process open instead of only reporting that something did.
	reportLoopRunning  atomic.Bool
	channelLoopRunning atomic.Bool

	// mu guards the collector, the followed log sources and the lifetime
	// context, which a config.sync push replaces while the report loop and the
	// signal handler are reading them.
	mu          sync.Mutex
	collector   *collector.Collector
	baseCfg     *config.Config
	follows     map[string]followHandle
	lifetimeCtx context.Context
}

// followHandle is one running tailer.Follow loop and the source it follows.
type followHandle struct {
	src    config.LogSource
	cancel context.CancelFunc
}

// newAgent builds the collaborators in dependency order and returns an agent
// ready to run.
func newAgent(cfg *config.Config, token string, synth *synthetic.Source, logger *slog.Logger) (*agent, error) {
	// The Docker client is built for the collector's container inventory. An
	// error here is a misconfigured docker block rather than an unreachable
	// daemon — an unreachable daemon is a fact the collector reports as a
	// runtime error on every report — so the agent logs it and reports with no
	// container list instead of refusing to start (AAP §0.4.2's degrade, not
	// fail, rule).
	var lister collector.ContainerLister
	if dockerClient, err := docker.New(cfg.Docker); err != nil {
		logger.Warn("the container inventory is unavailable: the Docker client could not be built",
			slog.String("error", reporter.SafeErrorText(token, err)),
		)
	} else {
		lister = dockerClient
	}

	col, err := collector.New(cfg, collector.Deps{Containers: lister})
	if err != nil {
		return nil, fmt.Errorf("build the collector: %w", err)
	}

	tl, err := tailer.New(tailer.Options{
		BackendURL: cfg.BackendURL,
		HostID:     cfg.HostID,
		Token:      token,
		StateDir:   cfg.StateDir,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("build the log tailer: %w", err)
	}

	rep, err := reporter.New(cfg, reporter.Options{
		Token:        token,
		AgentVersion: version,
		Logger:       logger,
	})
	if err != nil {
		tl.Close()
		return nil, fmt.Errorf("build the report client: %w", err)
	}

	a := &agent{
		logger:        logger,
		interval:      cfg.ReportInterval.Duration(),
		reporter:      rep,
		tailer:        tl,
		synth:         synth,
		playbackStart: time.Now(),
		lister:        lister,
		collector:     col,
		baseCfg:       cfg,
		follows:       make(map[string]followHandle),
	}

	// The control channel's seams. The Docker operator builds its own client
	// over the same configuration and reports itself unavailable when the socket
	// cannot be reached, which the router answers with runtime_unavailable
	// rather than dropping the operation.
	ctx := context.Background()
	dockerOp, err := channel.NewDockerOperator(ctx, cfg.Docker, logger)
	if err != nil {
		logger.Warn("container operations are unavailable on the control channel",
			slog.String("error", reporter.SafeErrorText(token, err)),
		)
		dockerOp = nil
	}
	ptyMgr := channel.NewPTYManager(channel.PTYOptions{Limits: cfg.PTY.Limits(), Log: logger})
	deployer := channel.NewDeployer(cfg.DeploymentTargets, logger, col.SystemdAvailable)
	backfillFor := func(c *config.Config) *channel.LogBackfill {
		return channel.NewLogBackfill(c.LogSources, channel.NewTailerBackfillReader(tl), logger)
	}

	router, err := channel.NewRouter(channel.RouterOptions{
		Config:      cfg,
		Logger:      logger,
		Token:       token,
		Docker:      dockerOp,
		PTY:         ptyMgr,
		Deployer:    deployer,
		Backfill:    backfillFor(cfg),
		BackfillFor: backfillFor,
		OnConfig:    a.adopt,
	})
	if err != nil {
		tl.Close()
		return nil, fmt.Errorf("build the control channel router: %w", err)
	}
	a.router = router

	client, err := channel.NewClient(channel.ClientOptions{
		BackendURL:   cfg.BackendURL,
		HostID:       cfg.HostID,
		Token:        token,
		AgentVersion: version,
		Logger:       logger,
	})
	if err != nil {
		tl.Close()
		return nil, fmt.Errorf("build the control channel client: %w", err)
	}
	a.channel = client
	router.Bind(client)
	router.Attach(client)

	return a, nil
}

// runWithContext starts the log follows, the control channel and the report
// loop, and blocks until ctx ends — a signal in the real process, or the
// control plane refusing this host's credentials outright — then drains.
func (a *agent) runWithContext(ctx context.Context) int {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The follows a config.sync push starts are parented here, so the process's
	// own cancellation stops a pushed source exactly as it stops one the local
	// configuration named.
	a.mu.Lock()
	a.lifetimeCtx = runCtx
	a.mu.Unlock()

	var wg sync.WaitGroup

	// Log follows first, so a log source's first poll happens before the first
	// report rather than a cycle later.
	a.reconcileFollows(runCtx, a.baseCfg.LogSources)

	// The control channel reconnects on its own for as long as ctx lives. An
	// authentication refusal is the one failure it reports as terminal: the
	// token is wrong or revoked, so it does not reconnect in a storm
	// (AAP §0.7.3's 1008 rule).
	//
	// A refusal ends the process rather than the socket alone, which is what
	// docs/agent.md documents. Every request the agent makes — the report POST
	// as much as the channel upgrade — presents the same token, so a refused
	// token leaves nothing that would keep working, and exiting lets systemd
	// start the agent again with the token an operator has just rotated into
	// token_file.
	var authFailed atomic.Bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.channelLoopRunning.Store(true)
		defer a.channelLoopRunning.Store(false)
		err := a.channel.Connect(runCtx)
		switch {
		case err == nil, errors.Is(err, context.Canceled):
			return
		case errors.Is(err, channel.ErrAuthFailed):
			authFailed.Store(true)
			a.logger.Error("the control plane refused this host's credentials; stopping",
				slog.String("error", a.reporter.SafeError(err)),
			)
			cancel()
		default:
			a.logger.Error("the control channel stopped", slog.String("error", a.reporter.SafeError(err)))
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		a.reportLoop(runCtx)
	}()

	<-runCtx.Done()
	a.logger.Info("shutting down")

	// Close the control socket so the connection ends promptly, stop the log
	// follows so none is still reading while the tailer flushes its positions,
	// and then wait for the supervised loops to finish inside the drain budget.
	_ = a.channel.Close()
	a.router.Close()
	a.stopFollows()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	drained := false
	select {
	case <-done:
		drained = true
	case <-time.After(shutdownDrain):
	}

	// Positions are flushed once nothing is following any more.
	a.tailer.Close()
	_ = a.reporter.Close()

	if !drained {
		a.logger.Error("the shutdown drain outlived its deadline; exiting with loops still running",
			slog.Duration("after", shutdownDrain),
			slog.String("loops", strings.Join(a.runningLoops(), ",")),
		)
		return 1
	}
	if authFailed.Load() {
		return 1
	}
	return 0
}

// runningLoops names the supervised loops that had not returned when the drain
// deadline passed, so the failure says which loop held the process open.
func (a *agent) runningLoops() []string {
	loops := make([]string, 0, 2)
	if a.reportLoopRunning.Load() {
		loops = append(loops, "report")
	}
	if a.channelLoopRunning.Load() {
		loops = append(loops, "control_channel")
	}
	return loops
}

// adopt installs a configuration a config.sync push brought in: it rebuilds the
// collector from it and reconciles the followed log sources.
//
// It runs on the control channel's reader goroutine, so it does no I/O beyond
// what collector.New does (a single systemctl probe) and starts goroutines for
// the follows it adds.
func (a *agent) adopt(next *config.Config) {
	col, err := collector.New(next, collector.Deps{Containers: a.lister})
	if err != nil {
		a.logger.Error("the pushed configuration could not build a collector; keeping the running one",
			slog.String("error", a.reporter.SafeError(err)),
		)
	} else {
		a.mu.Lock()
		a.collector = col
		a.baseCfg = next
		a.mu.Unlock()
	}
	a.reconcileFollows(a.lifetime(), next.LogSources)
}

// lifetime is the context the process runs under. A config.sync push arrives
// long after startup, so the follows it starts are parented here rather than to
// a background context: a follow the operator pushed must stop at shutdown as
// surely as one agent.yaml named.
func (a *agent) lifetime() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lifetimeCtx == nil {
		return context.Background()
	}
	return a.lifetimeCtx
}

// stopFollows cancels every running log follow and forgets it. It runs once
// during the drain, before the tailer flushes its positions, so no follow is
// still appending to the positions store that is being written.
func (a *agent) stopFollows() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, handle := range a.follows {
		handle.cancel()
		delete(a.follows, id)
	}
}

// reconcileFollows makes the running set of log follows match sources: a source
// that was removed or changed is cancelled, a source that is new is started.
//
// A removed source's follow is cancelled rather than left running because the
// operator removed it: continuing to tail and ship a file nobody configured is
// the opposite of what the removal asked for.
func (a *agent) reconcileFollows(ctx context.Context, sources []config.LogSource) {
	if a.tailer == nil {
		return
	}
	desired := make(map[string]config.LogSource, len(sources))
	for _, src := range sources {
		desired[src.ID] = src
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.follows == nil {
		a.follows = make(map[string]followHandle)
	}
	for id, handle := range a.follows {
		want, keep := desired[id]
		if keep && sameSource(handle.src, want) {
			continue
		}
		handle.cancel()
		delete(a.follows, id)
	}
	for id, src := range desired {
		if _, running := a.follows[id]; running {
			continue
		}
		followCtx, cancel := context.WithCancel(ctx)
		a.follows[id] = followHandle{src: src, cancel: cancel}
		go a.follow(followCtx, src)
	}
}

// follow runs one log source's follow loop until its context ends. A source the
// tailer refuses — a path outside its allowed_roots, an unreadable file — is
// logged and dropped: it must not stop the other sources or the report loop.
func (a *agent) follow(ctx context.Context, src config.LogSource) {
	if err := a.tailer.Follow(ctx, src); err != nil && ctx.Err() == nil {
		a.logger.Warn("the log source could not be followed",
			slog.String("source_id", src.ID),
			slog.String("error", a.reporter.SafeError(err)),
		)
	}
}

// sameSource reports whether two definitions of one log source follow the same
// file with the same trust anchors.
func sameSource(a, b config.LogSource) bool {
	if a.ID != b.ID || a.Path != b.Path || len(a.AllowedRoots) != len(b.AllowedRoots) {
		return false
	}
	for i := range a.AllowedRoots {
		if a.AllowedRoots[i] != b.AllowedRoots[i] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Report loop
// ---------------------------------------------------------------------------

// reportLoop collects a snapshot and ships it every report_interval, with ±1s
// of jitter on each cycle (AAP §0.4.2), until ctx ends.
//
// The interval is read once, here: a config.sync payload carries the log
// sources, the deployment targets and the service checks and nothing else, so
// report_interval is fixed by the local configuration for this process's
// lifetime and a restart is what changes it.
//
// The schedule is anchored on the cycle's deadline rather than on when the work
// finished: a slow collection must not stretch the cadence, and a cycle that
// overran its interval reports immediately rather than waiting again.
func (a *agent) reportLoop(ctx context.Context) {
	a.reportLoopRunning.Store(true)
	defer a.reportLoopRunning.Store(false)

	interval := a.interval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	logger := a.logger
	logger.Info("report loop started",
		slog.Duration("interval", interval),
		slog.Duration("jitter", reportJitterFor(interval)),
	)

	// The first cycle's deadline is now, so the report goes out as soon as the
	// agent starts: a restarted host is not invisible for a whole interval.
	deadline := time.Now()
	for {
		if wait := time.Until(deadline); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		} else if ctx.Err() != nil {
			return
		}

		cycle := time.Now()
		used := interval + jitterOffset(interval)
		a.sendReport(ctx, cycle, used)

		deadline = deadline.Add(used)
		if deadline.Before(time.Now()) {
			// The cycle overran its interval — a slow backend, a long
			// collection. The next report goes out at once, which is what the
			// cadence promise asks: the interval is not a gap compounded by work.
			deadline = time.Now()
		}
	}
}

// sendReport runs one collection and one report delivery. The reporter logs
// every delivery outcome itself — accepted and duplicate at DEBUG, the spooled
// and dropped ones at WARN, a refused credential at ERROR — so this function
// logs only the report that could neither be delivered nor spooled, the one
// failure the reporter's outcome records do not cover. It never returns an
// error: a failed report is either spooled or refused by the control plane, and
// both are logged and counted for the next cycle, not something that stops the
// loop.
func (a *agent) sendReport(ctx context.Context, cycle time.Time, used time.Duration) {
	if ctx.Err() != nil {
		return
	}
	a.mu.Lock()
	col := a.collector
	a.mu.Unlock()

	// The collection gets its own bounded context derived from the process's
	// without its cancellation: a SIGTERM arriving mid-collection lets the
	// snapshot finish so the report can be delivered (or spooled) rather than
	// dropped on the floor.
	collectCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownDrain)
	snap, err := col.Collect(collectCtx)
	cancel()
	if err != nil {
		a.logger.Warn("the host could not be collected for this report",
			slog.String("error", a.reporter.SafeError(err)),
		)
		return
	}

	// The interval this cycle actually used, which is what the control plane
	// stores and shows as measured drift (AAP §0.4.2), and the rounded figure the
	// schema carries: a whole number of seconds in [1, 3600].
	snap.IntervalSeconds = intervalSeconds(used)

	if a.synth != nil {
		a.applySynthetic(&snap, cycle)
	}

	reportCtx, cancelReport := context.WithTimeout(context.WithoutCancel(ctx), shutdownDrain)
	_, reportErr := a.reporter.Report(reportCtx, snap)
	cancelReport()

	if reportErr != nil {
		// The returned error names the state directory path and a filesystem
		// message, so it can be long and can carry the token that path holds.
		// The reporter owns both the bound and the redaction, so the rendering is
		// asked of it rather than applied here (AAP §0.14.1: agent logs are
		// always safe to paste).
		a.logger.Error("the report could not be delivered",
			slog.Time("collected_at", snap.CollectedAt),
			slog.String("error", a.reporter.SafeError(reportErr)),
		)
	}
}

// applySynthetic replaces the report's four metric families with the scenario's
// values for this cycle and removes the processes the step says have crashed.
//
// The scenario's timeline is anchored when the agent loaded it: the source's
// start_at is the instant step 0 begins, so an agent started today still plays
// from the first step in real time instead of landing on the scenario's held
// last step. Only the metrics are replayed — the host inventory stays real, as
// AAP §0.10.1 states.
func (a *agent) applySynthetic(snap *collector.Snapshot, cycle time.Time) {
	at := a.synth.StartAt().Add(cycle.Sub(a.playbackStart))
	snap.Metrics = a.synth.Sample(at)
	if removed := a.synth.RemoveProcesses(at); len(removed) > 0 {
		snap.Inventory.Processes = dropProcesses(snap.Inventory.Processes, removed)
	}
}

// dropProcesses returns processes without the named ones, keeping the slice
// non-nil so the report still serialises an empty list as [].
func dropProcesses(processes []collector.Process, names []string) []collector.Process {
	if len(processes) == 0 || len(names) == 0 {
		return processes
	}
	gone := make(map[string]bool, len(names))
	for _, name := range names {
		gone[name] = true
	}
	out := make([]collector.Process, 0, len(processes))
	for _, p := range processes {
		if gone[p.Name] {
			continue
		}
		out = append(out, p)
	}
	return out
}

// reportJitterFor bounds the jitter to the configured ±1s but never to more
// than a quarter of the interval, so a test's millisecond interval is not
// jittered into a negative wait.
func reportJitterFor(interval time.Duration) time.Duration {
	limit := reportJitter
	if quarter := interval / 4; quarter < limit {
		limit = quarter
	}
	if limit < 0 {
		return 0
	}
	return limit
}

// jitterOffset returns a value in [-limit, +limit) for the interval's jitter.
func jitterOffset(interval time.Duration) time.Duration {
	limit := reportJitterFor(interval)
	if limit <= 0 {
		return 0
	}
	span := int64(2 * limit)
	return time.Duration(rand.Int64N(span)) - limit
}

// intervalSeconds renders the interval a cycle used as the whole number of
// seconds the report schema accepts ([1, 3600]).
func intervalSeconds(used time.Duration) int {
	seconds := int((used + 500*time.Millisecond) / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	if seconds > 3600 {
		seconds = 3600
	}
	return seconds
}
