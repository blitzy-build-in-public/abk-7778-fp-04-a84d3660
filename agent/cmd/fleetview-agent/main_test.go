package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/reporter"
)

func TestVersionFlagPrintsTheVersionAndExitsZero(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--version"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if got, want := strings.TrimSpace(stdout.String()), "fleetview-agent "+version; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
}

func TestUnknownFlagAndStrayArgumentExitTwo(t *testing.T) {
	cases := [][]string{
		{"--nope"},
		{"--version", "extra"},
	}
	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) = %d, want 2", args, code)
		}
	}
}

func TestUnknownLogLevelIsRejected(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--log-level", "loud", "--version"}, &stdout, &stderr); code != 0 {
		// --version wins: it is answered before the level is parsed.
		t.Fatalf("run(--version) = %d, want 0", code)
	}
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"--log-level", "loud"}, &stdout, &stderr); code != 2 {
		t.Fatalf("run(--log-level loud) = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "debug, info, warn or error") {
		t.Errorf("stderr = %q, want the accepted levels named", stderr.String())
	}
}

func TestMissingConfigurationExitsNonZero(t *testing.T) {
	var stdout, stderr bytes.Buffer
	path := filepath.Join(t.TempDir(), "absent.yaml")
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "the agent configuration could not be loaded") {
		t.Errorf("stderr = %q, want the configuration failure logged", stderr.String())
	}
}

// unitFile is the systemd unit deploy/agent/install.sh installs verbatim as
// /etc/systemd/system/fleetview-agent.service, resolved from this package's
// directory (agent/cmd/fleetview-agent).
const unitFile = "../../../deploy/agent/fleetview-agent.service"

// TestUnitExecStartMatchesTheConfigFlagContract pins the command line in
// deploy/agent/fleetview-agent.service to the flag parser and the default
// configuration path in this package. The unit starts the agent with
// --config /etc/fleetview/agent.yaml and install.sh writes that same file, so a
// renamed flag, a different spelling of it or a moved default breaks the start
// of every installed host at once — a breakage that would otherwise show only
// in each host's journal.
func TestUnitExecStartMatchesTheConfigFlagContract(t *testing.T) {
	text, err := os.ReadFile(unitFile)
	if err != nil {
		t.Fatalf("read %s: %v", unitFile, err)
	}
	argv, err := unitExecStart(string(text))
	if err != nil {
		t.Fatalf("parse %s: %v", unitFile, err)
	}
	if got := filepath.Base(argv[0]); got != "fleetview-agent" {
		t.Fatalf("ExecStart runs %q, want the fleetview-agent binary", argv[0])
	}

	// The unit passes the configuration path either as --config PATH or as
	// --config=PATH; the flag package accepts both, so this test does too and
	// holds the unit to naming the flag and this package's own default path.
	configPath := ""
	for i := 1; i < len(argv); i++ {
		switch {
		case argv[i] == "--config":
			if i+1 >= len(argv) {
				t.Fatalf("ExecStart's --config carries no path: %v", argv)
			}
			configPath = argv[i+1]
			i++
		case strings.HasPrefix(argv[i], "--config="):
			configPath = strings.TrimPrefix(argv[i], "--config=")
		}
	}
	if configPath == "" {
		t.Fatalf("ExecStart passes no --config flag: %v", argv)
	}
	if configPath != defaultConfigPath {
		t.Errorf("ExecStart's config path = %q, want the agent's default %q", configPath, defaultConfigPath)
	}

	// Replay the unit's own arguments with the path pointed at a file that
	// cannot exist: exit 2 would mean the parser rejected a flag the unit
	// passes, exit 1 is the load failing on the absent file — and the path in
	// the log is what shows the unit's spelling was the one parsed. Nothing on
	// this host's /etc decides the outcome.
	absent := filepath.Join(t.TempDir(), "absent.yaml")
	args := append([]string(nil), argv[1:]...)
	for i, arg := range args {
		switch {
		case arg == configPath:
			args[i] = absent
		case strings.HasSuffix(arg, "="+configPath):
			args[i] = strings.TrimSuffix(arg, configPath) + absent
		}
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), args, &stdout, &stderr); code != 1 {
		t.Fatalf("run(%v) = %d, want 1: the unit's flags must parse and the missing configuration must fail the load, not the parse (exit 2); stderr: %s",
			args, code, stderr.String())
	}
	if !strings.Contains(stderr.String(), absent) {
		t.Errorf("stderr = %q, want the configuration path %q named in the failure", stderr.String(), absent)
	}
}

// unitExecStart returns the argv a systemd unit's ExecStart= lines spell.
//
// systemd allows several ExecStart= lines, and an empty one resets the list, so
// the unit this agent ships must carry exactly one non-empty line: a second
// invocation would be a command line no test here reads.
func unitExecStart(text string) ([]string, error) {
	var cmds [][]string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "ExecStart=") {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(line, "ExecStart="))
		if value == "" {
			continue
		}
		cmds = append(cmds, strings.Fields(value))
	}
	switch len(cmds) {
	case 0:
		return nil, errors.New("no ExecStart= line")
	case 1:
		return cmds[0], nil
	default:
		return nil, fmt.Errorf("%d ExecStart= lines, want one", len(cmds))
	}
}

func TestInvalidConfigurationIsRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.yaml")
	body := "backend_url: http://127.0.0.1:8000\nhost_id: host-1\nunknown_key: 1\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "unknown_key") {
		t.Errorf("stderr = %q, want the unknown key named", stderr.String())
	}
}

func TestMissingTokenFileExitsNonZero(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.yaml")
	body := "backend_url: http://127.0.0.1:8000\n" +
		"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
		"state_dir: " + filepath.Join(dir, "state") + "\n" +
		"token_file: " + filepath.Join(dir, "missing.token") + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "the agent token could not be read") {
		t.Errorf("stderr = %q, want the token failure logged", stderr.String())
	}
}

func TestReadTokenTrimsWhitespaceAndRefusesAnEmptyFile(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.token")
	if err := os.WriteFile(good, []byte("  secret-value\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	got, err := readToken(good)
	if err != nil {
		t.Fatalf("readToken: %v", err)
	}
	if got != "secret-value" {
		t.Errorf("token = %q, want the trimmed value", got)
	}

	empty := filepath.Join(dir, "empty.token")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	if _, err := readToken(empty); err == nil {
		t.Error("an empty token file was accepted")
	}
	if _, err := readToken(filepath.Join(dir, "absent.token")); err == nil {
		t.Error("a missing token file was accepted")
	}
}

// TestReadTokenRefusesALooseMode pins the token file's mode as part of its
// contract: the token is the host's whole identity to the control plane, so a
// file another user can read is refused rather than used, and the refusal names
// the path and the mode while never echoing the bytes.
func TestReadTokenRefusesALooseMode(t *testing.T) {
	dir := t.TempDir()
	const secret = "agent-token-must-not-leak"

	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{name: "group readable", mode: 0o640},
		{name: "world readable", mode: 0o644},
		{name: "group writable", mode: 0o620},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-")+".token")
			if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
				t.Fatalf("write token: %v", err)
			}
			// Chmod explicitly: WriteFile's mode is masked by the process umask,
			// so a restrictive umask would otherwise leave the file refused for
			// a reason the case did not choose.
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatalf("chmod token: %v", err)
			}
			_, err := readToken(path)
			if err == nil {
				t.Fatalf("readToken accepted a token file at mode %04o", tc.mode)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the refusal echoed the token: %v", err)
			}
			if !strings.Contains(err.Error(), "0600") {
				t.Errorf("error = %q, want the required mode named", err.Error())
			}
		})
	}

	// A directory at the token's path is not a token: it must not be read or
	// block the startup that reads it.
	if _, err := readToken(dir); err == nil {
		t.Error("readToken accepted a directory as the token file")
	}
}

// TestLooseTokenModeStopsStartupBeforeAnyConnection pins the placement of the
// check: run returns 1 naming the token file before a collector, a reporter or
// a channel exists, so a credential that cannot be trusted never opens a
// connection to the control plane.
func TestLooseTokenModeStopsStartupBeforeAnyConnection(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "agent.token")
	if err := os.WriteFile(tokenPath, []byte("agent-token-must-not-leak\n"), 0o644); err != nil {
		t.Fatalf("write token: %v", err)
	}
	if err := os.Chmod(tokenPath, 0o644); err != nil {
		t.Fatalf("chmod token: %v", err)
	}
	path := filepath.Join(dir, "agent.yaml")
	body := "backend_url: http://127.0.0.1:1\n" +
		"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
		"state_dir: " + filepath.Join(dir, "state") + "\n" +
		"token_file: " + tokenPath + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	out := stderr.String()
	if !strings.Contains(out, "the agent token could not be read") {
		t.Errorf("stderr = %q, want the token failure logged", out)
	}
	if !strings.Contains(out, tokenPath) {
		t.Errorf("stderr = %q, want the token path %q named", out, tokenPath)
	}
	if strings.Contains(out, "agent-token-must-not-leak") {
		t.Fatalf("the token reached the log: %s", out)
	}
	if !strings.Contains(out, "0644") {
		t.Errorf("stderr = %q, want the offending mode named", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); err == nil {
		t.Error("a state directory was created: a component was built despite the refused token")
	}
}

// maxLoggedErrorBytes is the reporter's maxErrorCauseBytes bound plus the
// ellipsis capText marks a cut text with: no error attribute the agent logs may
// exceed it.
const maxLoggedErrorBytes = 200 + len("...")

// decodeJSONLogRecord parses one line of the agent's JSON log output. The
// binary writes every record as JSON on stderr (docs/agent.md: "Logs are JSON
// on stderr"), so a test reads a value out of a record by parsing it, and a
// line that is not JSON fails the test that read it.
func decodeJSONLogRecord(t *testing.T, line string) map[string]any {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("stderr line is not a JSON log record: %v: %s", err, line)
	}
	return record
}

// TestStartupFailureLogsTheErrorBoundedAndRedacted pins the invariant the
// startup ERROR record ("the agent could not be started") must hold: building
// the collaborators fails with a filesystem message naming a state directory
// whose path holds the agent token, and the record's error attribute carries
// the reporter's redaction and bound rather than the raw text — no token or
// token prefix, "[redacted]" in its place, at most maxLoggedErrorBytes bytes
// and marked as truncated with "..." (AAP §0.14.1: agent logs are always safe
// to paste).
func TestStartupFailureLogsTheErrorBoundedAndRedacted(t *testing.T) {
	const token = "agent-token-must-not-leak"

	dir := t.TempDir()
	// The token is a component of the state directory's path, and the padding
	// makes the filesystem message built from that path run well past the bound
	// even after the token has been replaced, so the record proves the truncation
	// as well as the scrubbing.
	stateDir := filepath.Join(dir, token, strings.Repeat("padding-", 30), "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatalf("create the state directory: %v", err)
	}
	// A regular file where the spool directory belongs makes reporter.New fail
	// with a message naming the state directory's path — the startup failure the
	// finding names. The state directory itself exists, so the effective
	// configuration is simply absent and its reconciliation logs nothing.
	if err := os.WriteFile(filepath.Join(stateDir, "spool"), []byte("not a directory\n"), 0o600); err != nil {
		t.Fatalf("write the obstructing file: %v", err)
	}

	tokenPath := filepath.Join(dir, "agent.token")
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	// WriteFile's mode is masked by the process umask, so set it explicitly:
	// readToken refuses anything readable beyond its owner.
	if err := os.Chmod(tokenPath, 0o600); err != nil {
		t.Fatalf("chmod token: %v", err)
	}

	path := filepath.Join(dir, "agent.yaml")
	body := "backend_url: http://127.0.0.1:1\n" +
		"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
		"state_dir: " + stateDir + "\n" +
		"token_file: " + tokenPath + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}

	out := stderr.String()
	if strings.Contains(out, token) {
		t.Fatalf("the agent token reached the agent's log: %s", out)
	}
	if strings.Contains(out, token[:16]) {
		t.Fatalf("a prefix of the agent token reached the agent's log: %s", out)
	}

	var (
		value string
		found bool
	)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		record := decodeJSONLogRecord(t, line)
		if record["msg"] != "the agent could not be started" {
			continue
		}
		attr, ok := record["error"].(string)
		if !ok {
			t.Fatalf("the startup failure record carries no error attribute: %s", line)
		}
		value, found = attr, true
	}
	if !found {
		t.Fatalf("no record reported the startup failure: %s", out)
	}
	if len(value) > maxLoggedErrorBytes {
		t.Errorf("the logged error attribute is %d bytes, want at most %d: %q", len(value), maxLoggedErrorBytes, value)
	}
	if !strings.HasSuffix(value, "...") {
		t.Errorf("the logged error attribute was not marked as truncated: %q", value)
	}
	if !strings.Contains(value, "[redacted]") {
		t.Errorf("the token in the logged error attribute was not redacted: %q", value)
	}
}

// TestConfigurationLoadFailureLogsTheErrorBounded covers the sites that run
// before the token is read: there is no credential to scrub yet, but the text a
// broken configuration file echoes — here a long value the file supplied — is
// still bounded rather than printed whole (AAP §0.14.1: agent logs are always
// safe to paste).
func TestConfigurationLoadFailureLogsTheErrorBounded(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.yaml")
	// A relative token_file is refused, and the refusal quotes the value the
	// file supplied, so the raw error text runs past the bound.
	longValue := strings.Repeat("x", 300)
	body := "backend_url: http://127.0.0.1:8000\n" +
		"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
		"token_file: " + longValue + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}

	out := stderr.String()
	var (
		value string
		found bool
	)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		record := decodeJSONLogRecord(t, line)
		if record["msg"] != "the agent configuration could not be loaded" {
			continue
		}
		attr, ok := record["error"].(string)
		if !ok {
			t.Fatalf("the configuration failure record carries no error attribute: %s", line)
		}
		value, found = attr, true
	}
	if !found {
		t.Fatalf("no record reported the configuration failure: %s", out)
	}
	if len(value) > maxLoggedErrorBytes {
		t.Errorf("the logged error attribute is %d bytes, want at most %d: %q", len(value), maxLoggedErrorBytes, value)
	}
	if !strings.HasSuffix(value, "...") {
		t.Errorf("the logged error attribute was not marked as truncated: %q", value)
	}
	if strings.Contains(value, longValue) {
		t.Errorf("the configuration value was logged whole: %q", value)
	}
}

// TestRunningLoopsNamesWhatHeldTheProcessOpen pins the names the drain timeout
// line carries, so a shutdown that outlived its deadline says which loop was
// still executing rather than only that something was.
func TestRunningLoopsNamesWhatHeldTheProcessOpen(t *testing.T) {
	a := &agent{}
	if got := a.runningLoops(); len(got) != 0 {
		t.Errorf("runningLoops() = %v, want none while no loop runs", got)
	}
	a.reportLoopRunning.Store(true)
	if got := a.runningLoops(); len(got) != 1 || got[0] != "report" {
		t.Errorf("runningLoops() = %v, want [report]", got)
	}
	a.channelLoopRunning.Store(true)
	if got := a.runningLoops(); len(got) != 2 || got[0] != "report" || got[1] != "control_channel" {
		t.Errorf("runningLoops() = %v, want [report control_channel]", got)
	}
	a.reportLoopRunning.Store(false)
	if got := a.runningLoops(); len(got) != 1 || got[0] != "control_channel" {
		t.Errorf("runningLoops() = %v, want [control_channel]", got)
	}
}

func TestParseLogLevel(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"debug", "DEBUG"},
		{"INFO", "INFO"},
		{"", "INFO"},
		{"warn", "WARN"},
		{"error", "ERROR"},
	} {
		got, err := parseLogLevel(tc.raw)
		if err != nil {
			t.Fatalf("parseLogLevel(%q): %v", tc.raw, err)
		}
		if got.String() != tc.want {
			t.Errorf("parseLogLevel(%q) = %s, want %s", tc.raw, got, tc.want)
		}
	}
	if _, err := parseLogLevel("verbose"); err == nil {
		t.Error("parseLogLevel accepted an unknown level")
	}
}

func TestDropProcessesRemovesTheNamedOnes(t *testing.T) {
	procs := []collector.Process{
		{PID: 1, Name: "systemd"},
		{PID: 2, Name: "redis-server"},
		{PID: 3, Name: "nginx"},
	}
	kept := dropProcesses(procs, []string{"redis-server"})
	if len(kept) != 2 {
		t.Fatalf("kept %d processes, want 2: %+v", len(kept), kept)
	}
	for _, p := range kept {
		if p.Name == "redis-server" {
			t.Errorf("redis-server survived the removal: %+v", p)
		}
	}
	// A removal that matches nothing changes nothing, and an empty input stays
	// empty rather than becoming nil.
	if got := dropProcesses(procs, []string{"absent"}); len(got) != len(procs) {
		t.Errorf("dropProcesses removed something for an absent name: %+v", got)
	}
	if got := dropProcesses(nil, []string{"redis-server"}); got != nil {
		t.Errorf("dropProcesses(nil) = %+v, want nil", got)
	}
}

// TestSendReportLogsTheReportErrorBoundedAndRedacted drives the report loop's
// one error path: a report that can be neither delivered nor spooled makes
// Report hand back an error naming a path under the state directory, and the
// ERROR record the loop logs for it must carry the reporter's bound and
// redaction rather than the raw text. The state directory's path holds the
// agent token, which is the shape the runtime reproduction had — a filesystem
// message naming the full path, credential included, several hundred bytes long
// (AAP §0.14.1: agent logs are always safe to paste).
func TestSendReportLogsTheReportErrorBoundedAndRedacted(t *testing.T) {
	const token = "agent-token-must-not-leak"

	// A closed loopback port stands in for the control plane, so no report can
	// be delivered and the spool append is the call that fails below.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	backendURL := "http://" + ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close the listener: %v", err)
	}

	// The token sits in the path early enough to be inside the bound and the
	// path is long enough that the filesystem message built from it runs past
	// it, so the logged attribute is both redacted and truncated.
	stateDir := filepath.Join(t.TempDir(), token, "fleetview-host-state")
	cfg := &config.Config{
		BackendURL:    backendURL,
		HostID:        "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		StateDir:      stateDir,
		SpoolMaxBytes: config.DefaultSpoolMaxBytes,
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	rep, err := reporter.New(cfg, reporter.Options{Token: token, AgentVersion: version, Logger: logger})
	if err != nil {
		t.Fatalf("reporter.New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })

	col, err := collector.New(cfg, collector.Deps{})
	if err != nil {
		t.Fatalf("collector.New: %v", err)
	}

	// Break the spool once New has succeeded. Every append opens the records
	// file by path, and a directory in its place fails that open with the
	// filesystem's own message naming the path — the failure the reproduction
	// hit. Obstructing the path rather than chmod'ing it is what works under
	// both the unprivileged agent user and a root test run.
	records := filepath.Join(stateDir, "spool", "spool.ndjson")
	if err := os.Remove(records); err != nil {
		t.Fatalf("remove the spool records file: %v", err)
	}
	if err := os.Mkdir(records, 0o700); err != nil {
		t.Fatalf("put a directory where the spool records file was: %v", err)
	}

	a := &agent{logger: logger, reporter: rep, collector: col}
	a.sendReport(context.Background(), time.Now(), 30*time.Second)

	out := logs.String()
	if strings.Contains(out, token) {
		t.Fatalf("the agent token reached the agent's log: %s", out)
	}

	var (
		value string
		found bool
	)
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "the report could not be delivered") {
			continue
		}
		idx := strings.Index(line, `error="`)
		if idx < 0 {
			t.Fatalf("the report failure was logged without an error attribute: %s", line)
		}
		value = strings.TrimSuffix(line[idx+len(`error="`):], `"`)
		found = true
	}
	if !found {
		t.Fatalf("no log line reported the undeliverable report: %s", out)
	}
	if len(value) > maxLoggedErrorBytes {
		t.Errorf("the logged error attribute is %d bytes, want at most %d: %q", len(value), maxLoggedErrorBytes, value)
	}
	if !strings.HasSuffix(value, "...") {
		t.Errorf("the logged error attribute was not marked as truncated: %q", value)
	}
	if !strings.Contains(value, "[redacted]") {
		t.Errorf("the token in the logged error attribute was not redacted: %q", value)
	}
}

// newReportTestAgent assembles the agent sendReport needs against backendURL:
// a reporter and a collector over a fresh writable state directory, and the
// text log their records are written to so a test can count them.
func newReportTestAgent(t *testing.T, backendURL, token string) (*agent, *bytes.Buffer) {
	t.Helper()
	cfg := &config.Config{
		BackendURL:    backendURL,
		HostID:        "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		StateDir:      filepath.Join(t.TempDir(), "state"),
		SpoolMaxBytes: config.DefaultSpoolMaxBytes,
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	rep, err := reporter.New(cfg, reporter.Options{Token: token, AgentVersion: version, Logger: logger})
	if err != nil {
		t.Fatalf("reporter.New: %v", err)
	}
	t.Cleanup(func() { _ = rep.Close() })

	col, err := collector.New(cfg, collector.Deps{})
	if err != nil {
		t.Fatalf("collector.New: %v", err)
	}
	return &agent{logger: logger, reporter: rep, collector: col}, &logs
}

// countLogRecords counts the non-empty text log lines recorded at level that
// contain text, so a test can assert how many records one event earned there.
func countLogRecords(out, level, text string) int {
	n := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "level="+level) && strings.Contains(line, text) {
			n++
		}
	}
	return n
}

// TestSendReportLogsAnUnreachableOutcomeOnce pins the delivery outcome to
// exactly one record per cycle: the reporter logs the unreachable-and-spooled
// outcome itself as a WARN, sendReport contributes none of its own, and no
// ERROR record is logged for a spooled report.
func TestSendReportLogsAnUnreachableOutcomeOnce(t *testing.T) {
	const token = "agent-token-must-not-leak"

	// A closed loopback port stands in for a control plane that is down, so the
	// report cannot be delivered and is spooled.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on a loopback port: %v", err)
	}
	backendURL := "http://" + ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close the listener: %v", err)
	}

	a, logs := newReportTestAgent(t, backendURL, token)
	a.sendReport(context.Background(), time.Now(), 30*time.Second)

	out := logs.String()
	if strings.Contains(out, token) {
		t.Fatalf("the agent token reached the agent's log: %s", out)
	}
	const reporterRecord = "reporter: the control plane could not be reached and the report was spooled"
	if got := countLogRecords(out, "WARN", reporterRecord); got != 1 {
		t.Errorf("WARN records reporting the unreachable, spooled outcome = %d, want exactly 1: %s", got, out)
	}
	if got := strings.Count(out, "the report was spooled for a later attempt"); got != 0 {
		t.Errorf("sendReport logged the spooled outcome %d time(s) of its own, want none: %s", got, out)
	}
	if got := countLogRecords(out, "ERROR", ""); got != 0 {
		t.Errorf("ERROR records for a spooled report = %d, want none: %s", got, out)
	}
}

// TestSendReportLogsARefusedCredentialOnce pins the auth-failure outcome to
// exactly one record per cycle: the reporter logs the refused token itself as
// an ERROR, sendReport contributes none of its own, and no other ERROR record
// is logged for that cycle.
func TestSendReportLogsARefusedCredentialOnce(t *testing.T) {
	const token = "agent-token-must-not-leak"

	// The control plane answering a report POST with the 401 an unknown agent
	// token earns.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"unauthorized","message":"unknown agent token"}}`))
	}))
	t.Cleanup(srv.Close)

	a, logs := newReportTestAgent(t, srv.URL, token)
	a.sendReport(context.Background(), time.Now(), 30*time.Second)

	out := logs.String()
	if strings.Contains(out, token) {
		t.Fatalf("the agent token reached the agent's log: %s", out)
	}
	if got := countLogRecords(out, "ERROR", "the agent token was rejected"); got != 1 {
		t.Errorf("ERROR records reporting the refused credential = %d, want exactly 1: %s", got, out)
	}
	if got := strings.Count(out, "the control plane refused this host's agent token"); got != 0 {
		t.Errorf("sendReport logged the refused credential %d time(s) of its own, want none: %s", got, out)
	}
	if got := countLogRecords(out, "ERROR", ""); got != 1 {
		t.Errorf("ERROR records for one refused report = %d, want exactly 1: %s", got, out)
	}
}

func TestJitterStaysInsideTheBound(t *testing.T) {
	for _, interval := range []time.Duration{30 * time.Second, 8 * time.Second, 2 * time.Second, 100 * time.Millisecond, time.Second} {
		limit := reportJitterFor(interval)
		if limit > reportJitter {
			t.Errorf("interval %s: jitter limit %s exceeds the ±%s bound", interval, limit, reportJitter)
		}
		if limit > interval/4 {
			t.Errorf("interval %s: jitter limit %s exceeds a quarter of the interval", interval, limit)
		}
		for i := 0; i < 200; i++ {
			off := jitterOffset(interval)
			if off > limit || off < -limit {
				t.Fatalf("interval %s: jitter %s is outside ±%s", interval, off, limit)
			}
		}
	}
	if got := reportJitterFor(30 * time.Second); got != reportJitter {
		t.Errorf("a 30s interval jitters by %s, want the full ±%s", got, reportJitter)
	}
}

func TestIntervalSecondsIsWholeAndClamped(t *testing.T) {
	cases := []struct {
		used time.Duration
		want int
	}{
		{used: 30 * time.Second, want: 30},
		{used: 29*time.Second + 400*time.Millisecond, want: 29},
		{used: 29*time.Second + 600*time.Millisecond, want: 30},
		{used: 31 * time.Second, want: 31},
		{used: 100 * time.Millisecond, want: 1},
		{used: 10 * time.Hour, want: 3600},
	}
	for _, tc := range cases {
		if got := intervalSeconds(tc.used); got != tc.want {
			t.Errorf("intervalSeconds(%s) = %d, want %d", tc.used, got, tc.want)
		}
	}
}

// TestEffectiveConfigReconciliationScrubsTheTokenFromItsRecords covers the two
// WARN records the reconciliation of the persisted effective configuration can
// write. The records name the effective file under state_dir, and a state
// directory's path can carry the agent token, so both the path attribute and
// the error attribute take the token scrub — which is why reconciliation runs
// only after readToken (AAP §0.14.1: agent logs are always safe to paste).
func TestEffectiveConfigReconciliationScrubsTheTokenFromItsRecords(t *testing.T) {
	const token = "agent-token-must-not-leak"

	cases := []struct {
		name string
		// content is what the persisted effective file holds.
		content string
		// wantMsg is the record the reconciliation owes for that content.
		wantMsg string
		// errorNamesPath is true when the error text itself quotes the file's
		// path, so the error attribute must be redacted as well as the path one.
		errorNamesPath bool
	}{
		{
			// A corrupt file fails the decode, whose message names the path.
			name:           "an unreadable effective configuration",
			content:        "not json at all\n",
			wantMsg:        "ignoring an unreadable effective configuration",
			errorNamesPath: true,
		},
		{
			// A valid payload naming a log source the local file never granted
			// is refused by ApplyManaged; the refusal names the source, and the
			// record's path attribute still names the file under state_dir.
			name: "an effective configuration this agent no longer accepts",
			content: `{"log_sources":[{"id":"9","path":"/var/log/pushed.log",` +
				`"allowed_roots":["/var/log"]}]}`,
			wantMsg: "ignoring an effective configuration this agent no longer accepts",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stateDir := filepath.Join(dir, token, "state")
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatalf("create the state directory: %v", err)
			}
			effective := filepath.Join(stateDir, config.EffectiveConfigFileName)
			if err := os.WriteFile(effective, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write the effective configuration: %v", err)
			}

			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			cfg := &config.Config{StateDir: stateDir}
			if got := adoptEffectiveConfig(cfg, token, logger); got != cfg {
				t.Errorf("adoptEffectiveConfig adopted a configuration it should have ignored")
			}

			out := logs.String()
			if strings.Contains(out, token) {
				t.Fatalf("the agent token reached the agent's log: %s", out)
			}
			if strings.Contains(out, token[:16]) {
				t.Fatalf("a prefix of the agent token reached the agent's log: %s", out)
			}

			var record map[string]any
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				if line == "" {
					continue
				}
				parsed := decodeJSONLogRecord(t, line)
				if parsed["msg"] == tc.wantMsg {
					record = parsed
				}
			}
			if record == nil {
				t.Fatalf("no %q record was logged: %s", tc.wantMsg, out)
			}
			attrs := []string{"path"}
			if tc.errorNamesPath {
				attrs = append(attrs, "error")
			}
			for _, attr := range attrs {
				value, ok := record[attr].(string)
				if !ok {
					t.Fatalf("the record carries no %s attribute: %v", attr, record)
				}
				if !strings.Contains(value, "[redacted]") {
					t.Errorf("the %s attribute was not redacted: %q", attr, value)
				}
			}
		})
	}
}

// TestStartupEffectiveConfigWarningScrubsTheToken drives run() through the two
// WARN records the reconciliation of a persisted effective configuration writes:
// the state directory's path carries the agent token, and the records name the
// effective file under it, so the path attribute — and the error attribute when
// its text quotes the path — must reach stderr scrubbed (AAP §0.14.1: agent logs
// are always safe to paste).
//
// A regular file where the spool directory belongs makes the reporter fail right
// after the warning, so run returns 1 without a network attempt — the same
// obstruction TestStartupFailureLogsTheErrorBoundedAndRedacted uses.
func TestStartupEffectiveConfigWarningScrubsTheToken(t *testing.T) {
	const token = "agent-token-must-not-leak"

	cases := []struct {
		name string
		// prepare places at <state_dir>/config.effective.json whatever the case
		// needs there for reconciliation to warn.
		prepare func(t *testing.T, stateDir string)
		// wantMsg is the record the reconciliation owes for that state.
		wantMsg string
		// errorNamesPath is true when the error text itself quotes the effective
		// file's path, so the error attribute must be scrubbed as well as the
		// path one.
		errorNamesPath bool
	}{
		{
			// A directory in the effective file's place makes os.ReadFile fail,
			// and its message quotes the path under the state directory.
			name: "an unreadable effective configuration",
			prepare: func(t *testing.T, stateDir string) {
				if err := os.Mkdir(filepath.Join(stateDir, config.EffectiveConfigFileName), 0o700); err != nil {
					t.Fatalf("put a directory at the effective configuration path: %v", err)
				}
			},
			wantMsg:        "ignoring an unreadable effective configuration",
			errorNamesPath: true,
		},
		{
			// A valid payload naming a log source the local file never granted is
			// refused by ApplyManaged; the refusal names the source, and the
			// record's path attribute still names the file under state_dir.
			name: "an effective configuration this agent no longer accepts",
			prepare: func(t *testing.T, stateDir string) {
				content := `{"log_sources":[{"id":"9","path":"/var/log/pushed.log",` +
					`"allowed_roots":["/var/log"]}]}`
				if err := os.WriteFile(filepath.Join(stateDir, config.EffectiveConfigFileName), []byte(content), 0o600); err != nil {
					t.Fatalf("write the effective configuration: %v", err)
				}
			},
			wantMsg: "ignoring an effective configuration this agent no longer accepts",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stateDir := filepath.Join(dir, token, "state")
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatalf("create the state directory: %v", err)
			}
			tc.prepare(t, stateDir)
			if err := os.WriteFile(filepath.Join(stateDir, "spool"), []byte("not a directory\n"), 0o600); err != nil {
				t.Fatalf("write the obstructing file: %v", err)
			}

			tokenPath := filepath.Join(dir, "agent.token")
			if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
				t.Fatalf("write token: %v", err)
			}
			// WriteFile's mode is masked by the process umask, so set it
			// explicitly: readToken refuses anything readable beyond its owner.
			if err := os.Chmod(tokenPath, 0o600); err != nil {
				t.Fatalf("chmod token: %v", err)
			}

			path := filepath.Join(dir, "agent.yaml")
			body := "backend_url: http://127.0.0.1:1\n" +
				"host_id: 01ARZ3NDEKTSV4RRFFQ69G5FAV\n" +
				"state_dir: " + stateDir + "\n" +
				"token_file: " + tokenPath + "\n"
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}

			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), []string{"--config", path}, &stdout, &stderr); code != 1 {
				t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
			}

			out := stderr.String()
			if strings.Contains(out, token) {
				t.Fatalf("the agent token reached the agent's log: %s", out)
			}
			if strings.Contains(out, token[:16]) {
				t.Fatalf("a prefix of the agent token reached the agent's log: %s", out)
			}

			var record map[string]any
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				if line == "" {
					continue
				}
				parsed := decodeJSONLogRecord(t, line)
				if parsed["msg"] == tc.wantMsg {
					record = parsed
				}
			}
			if record == nil {
				t.Fatalf("no %q record was logged: %s", tc.wantMsg, out)
			}

			value, ok := record["path"].(string)
			if !ok {
				t.Fatalf("the %q record carries no path attribute: %v", tc.wantMsg, record)
			}
			if !strings.Contains(value, "[redacted]") {
				t.Errorf("the path attribute was not redacted: %q", value)
			}
			if tc.errorNamesPath {
				errValue, ok := record["error"].(string)
				if !ok {
					t.Fatalf("the %q record carries no error attribute: %v", tc.wantMsg, record)
				}
				if !strings.Contains(errValue, "[redacted]") {
					t.Errorf("the error attribute was not redacted: %q", errValue)
				}
				if len(errValue) > maxLoggedErrorBytes {
					t.Errorf("the logged error attribute is %d bytes, want at most %d: %q", len(errValue), maxLoggedErrorBytes, errValue)
				}
			}
		})
	}
}
