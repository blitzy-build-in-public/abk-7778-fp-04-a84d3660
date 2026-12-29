package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/probe"
)

// recordedSystemctlShow is the output of
//
//	systemctl show --all --type=service \
//	  --property=Id,ActiveState,SubState,UnitFileState --no-pager
//
// recorded from a Debian host running nginx, redis, cron, postgresql and the
// agent's own unit. It is a constant in this file rather than a file under
// testdata/ because the simulated hosts are containers with no systemd (plan
// 0.10.1): these bytes are the whole of the systemd branch's coverage.
//
// The fixture deliberately carries what the parser must survive: a "static"
// unit (no [Install] section, so not enable-able), an "enabled-runtime" unit, a
// masked and a disabled one, a unit with no UnitFileState line at all, a .timer,
// a .mount and a .socket that --type=service should already have excluded, a
// property past the four requested, and a trailing block with no Id.
const recordedSystemctlShow = `Id=apt-daily.timer
ActiveState=active
SubState=waiting
UnitFileState=enabled

Id=cron.service
ActiveState=inactive
SubState=dead
UnitFileState=disabled

Id=data.mount
ActiveState=active
SubState=mounted
UnitFileState=generated

Id=dbus.socket
ActiveState=active
SubState=running
UnitFileState=static

Id=fleetview-agent.service
ActiveState=active
SubState=running
UnitFileState=static

Id=nginx.service
ActiveState=active
SubState=running
UnitFileState=enabled
LoadState=loaded

Id=postgresql.service
ActiveState=failed
SubState=failed
UnitFileState=masked

Id=redis-server.service
ActiveState=active
SubState=running
UnitFileState=enabled-runtime

Id=sshd.service
ActiveState=activating
SubState=start

ActiveState=active
SubState=running
UnitFileState=enabled
`

// wantRecordedUnits is what recordedSystemctlShow parses to: its .service units
// in name order, with systemd's state spellings verbatim and Enabled true only
// for "enabled" and "enabled-runtime".
var wantRecordedUnits = []Unit{
	{Name: "cron.service", ActiveState: "inactive", SubState: "dead", Enabled: false},
	{Name: "fleetview-agent.service", ActiveState: "active", SubState: "running", Enabled: false},
	{Name: "nginx.service", ActiveState: "active", SubState: "running", Enabled: true},
	{Name: "postgresql.service", ActiveState: "failed", SubState: "failed", Enabled: false},
	{Name: "redis-server.service", ActiveState: "active", SubState: "running", Enabled: true},
	{Name: "sshd.service", ActiveState: "activating", SubState: "start", Enabled: false},
}

// newSystemdCollector returns a Collector whose startup probe found a
// systemctl, so the unit path runs, with a nil run seam for a test to fill.
func newSystemdCollector(t *testing.T) *Collector {
	t.Helper()
	c, err := New(&config.Config{}, Deps{
		LookPath: func(name string) (string, error) {
			if name != "systemctl" {
				return "", fmt.Errorf("unexpected lookup %q", name)
			}
			return "/usr/bin/systemctl", nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if !c.SystemdAvailable() {
		t.Fatal("SystemdAvailable() = false after a successful probe, want true")
	}
	return c
}

// TestCollectUnitsWithoutSystemctlReturnsEmpty covers the branch the simulated
// hosts take (plan 0.10.1) and the promise of plan 0.4.3: where the probe found
// no systemctl the unit list is empty, and nothing is executed to re-learn a
// fact that cannot change while the host is up.
func TestCollectUnitsWithoutSystemctlReturnsEmpty(t *testing.T) {
	c, err := New(&config.Config{}, Deps{
		LookPath: func(string) (string, error) {
			return "", errors.New(`exec: "systemctl": executable file not found in $PATH`)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.SystemdAvailable() {
		t.Fatal("SystemdAvailable() = true after a failed probe, want false")
	}

	units, err := c.collectUnits(context.Background(), func(context.Context, string, ...string) ([]byte, error) {
		t.Error("collectUnits executed systemctl on a host whose probe found none")
		return nil, errors.New("systemctl must not run")
	})
	if err != nil {
		t.Errorf("collectUnits error = %v, want nil", err)
	}
	if units == nil {
		t.Error("collectUnits units = nil, want a non-nil empty slice so the report serialises []")
	}
	if len(units) != 0 {
		t.Errorf("collectUnits returned %d units, want 0", len(units))
	}
}

// TestCollectUnitsNilReceiverReturnsEmpty checks the guard's nil-receiver half:
// a nil *Collector carries no probe verdict, so collectUnits answers the same
// empty non-nil list a host without systemctl reports — the shape the report
// serialises as [] — and never reaches the seam it was handed. The nil-runner
// form is covered too, because the guard must answer before the default
// production runner is selected off the nil receiver.
func TestCollectUnitsNilReceiverReturnsEmpty(t *testing.T) {
	var none *Collector

	units, err := none.collectUnits(context.Background(), func(context.Context, string, ...string) ([]byte, error) {
		t.Error("collectUnits executed systemctl for a nil Collector")
		return nil, errors.New("systemctl must not run")
	})
	if err != nil {
		t.Errorf("collectUnits error = %v, want nil", err)
	}
	if units == nil {
		t.Error("collectUnits units = nil, want a non-nil empty slice so the report serialises []")
	}
	if len(units) != 0 {
		t.Errorf("collectUnits returned %d units, want 0", len(units))
	}

	units, err = none.collectUnits(context.Background(), nil)
	if err != nil {
		t.Errorf("collectUnits with a nil runner error = %v, want nil", err)
	}
	if units == nil {
		t.Error("collectUnits with a nil runner units = nil, want a non-nil empty slice so the report serialises []")
	}
	if len(units) != 0 {
		t.Errorf("collectUnits with a nil runner returned %d units, want 0", len(units))
	}
}

// TestCollectUnitsRunsFixedArgv pins the one invocation this package makes: a
// single argv array of constants with no shell (plan 0.4.3), and the parse of
// the answer it returns.
func TestCollectUnitsRunsFixedArgv(t *testing.T) {
	c := newSystemdCollector(t)

	var gotName string
	var gotArgs []string
	units, err := c.collectUnits(context.Background(),
		func(_ context.Context, name string, args ...string) ([]byte, error) {
			gotName, gotArgs = name, slices.Clone(args)
			return []byte(recordedSystemctlShow), nil
		})
	if err != nil {
		t.Fatalf("collectUnits: %v", err)
	}

	wantArgs := []string{
		"show",
		"--all",
		"--type=service",
		"--property=Id,ActiveState,SubState,UnitFileState",
		"--no-pager",
	}
	if gotName != "systemctl" {
		t.Errorf("command = %q, want systemctl", gotName)
	}
	if !slices.Equal(gotArgs, wantArgs) {
		t.Errorf("argv = %q, want %q", gotArgs, wantArgs)
	}
	// Every element is a constant of systemd.go: no unit name, path or request
	// value reaches the command line (plan 0.4.3).
	for _, arg := range gotArgs {
		if strings.Contains(arg, ".service") {
			t.Errorf("argv element %q names a unit, want only the fixed constants", arg)
		}
	}
	if !slices.Equal(units, wantRecordedUnits) {
		t.Errorf("units = %+v, want %+v", units, wantRecordedUnits)
	}
}

// TestCollectUnitsWrapsRunnerError checks that a failed read is returned
// wrapped, so the caller can tell what failed, and carries no units.
func TestCollectUnitsWrapsRunnerError(t *testing.T) {
	c := newSystemdCollector(t)

	sentinel := errors.New("exit status 1")
	units, err := c.collectUnits(context.Background(),
		func(context.Context, string, ...string) ([]byte, error) { return nil, sentinel })
	if !errors.Is(err, sentinel) {
		t.Fatalf("collectUnits error = %v, want it to wrap %v", err, sentinel)
	}
	if !strings.HasPrefix(err.Error(), "collect units: ") {
		t.Errorf("error = %q, want a collect units prefix", err)
	}
	if units != nil {
		t.Errorf("units = %+v, want nil on a failed read", units)
	}
}

// TestExecSystemctlRefusesWithoutSystemctl checks the runner's own guard: a
// Collector whose probe found no systemctl refuses the command rather than
// attempting it, and says why.
func TestExecSystemctlRefusesWithoutSystemctl(t *testing.T) {
	c, err := New(&config.Config{}, Deps{
		LookPath: func(string) (string, error) { return "", errors.New("not found") },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := c.execSystemctl(context.Background(), "systemctl", "show"); !errors.Is(err, errSystemdUnavailable) {
		t.Fatalf("execSystemctl error = %v, want %v", err, errSystemdUnavailable)
	}
	var none *Collector
	if _, err := none.execSystemctl(context.Background(), "systemctl", "show"); !errors.Is(err, errSystemdUnavailable) {
		t.Errorf("nil Collector error = %v, want %v", err, errSystemdUnavailable)
	}
}

// TestExecSystemctlPassesArgvElementWise checks the production runner hands its
// argv to the resolved binary element by element — no shell, so no word
// splitting and no expansion (plan 0.4.3). It uses a binary every POSIX host
// carries instead of systemctl, which this machine does not have.
func TestExecSystemctlPassesArgvElementWise(t *testing.T) {
	echo, err := exec.LookPath("echo")
	if err != nil {
		t.Skipf("no echo binary on this host: %v", err)
	}
	c := &Collector{systemdOK: true, systemdPath: echo}

	out, err := c.execSystemctl(context.Background(), "systemctl", "show", "--all", "a b; $(id)")
	if err != nil {
		t.Fatalf("execSystemctl: %v", err)
	}
	if got, want := strings.TrimRight(string(out), "\n"), "show --all a b; $(id)"; got != want {
		t.Errorf("stdout = %q, want %q: the arguments must reach the binary as one argv element each", got, want)
	}
}

// TestExecSystemctlFallsBackToNameWhenPathEmpty checks the runner's path
// fallback: a Collector whose probe found a systemctl but whose cached path is
// empty resolves the binary from the passed name, and the argv still reaches it
// element by element with no shell (plan 0.4.3).
func TestExecSystemctlFallsBackToNameWhenPathEmpty(t *testing.T) {
	echo, err := exec.LookPath("echo")
	if err != nil {
		t.Skipf("no echo binary on this host: %v", err)
	}
	c := &Collector{systemdOK: true}

	out, err := c.execSystemctl(context.Background(), echo, "show", "a b")
	if err != nil {
		t.Fatalf("execSystemctl with an empty systemdPath: %v", err)
	}
	if got, want := strings.TrimRight(string(out), "\n"), "show a b"; got != want {
		t.Errorf("stdout = %q, want %q: the passed name must resolve the binary and the arguments must reach it as one argv element each", got, want)
	}
}

// TestCollectUnitsNilRunnerUsesProductionRunner checks the seam's default: a
// nil runner falls through to the production command, and that command's
// failure comes back wrapped as the collect units error Collect degrades on.
func TestCollectUnitsNilRunnerUsesProductionRunner(t *testing.T) {
	c := newSystemdCollector(t)
	c.systemdPath = filepath.Join(t.TempDir(), "absent-systemctl")

	units, err := c.collectUnits(context.Background(), nil)
	if err == nil {
		t.Fatal("collectUnits with an absent systemctl binary = nil error, want a wrapped failure")
	}
	if !strings.HasPrefix(err.Error(), "collect units: ") {
		t.Errorf("error = %q, want a collect units prefix", err)
	}
	if units != nil {
		t.Errorf("units = %+v, want nil on a failed read", units)
	}
}

// TestParseUnitsRecordedOutput is the systemd branch's coverage (plan 0.10.1):
// a recorded `systemctl show` answer on a machine that has no systemd.
func TestParseUnitsRecordedOutput(t *testing.T) {
	got := parseUnits([]byte(recordedSystemctlShow))
	if !slices.Equal(got, wantRecordedUnits) {
		t.Fatalf("parseUnits = %+v, want %+v", got, wantRecordedUnits)
	}
	// The states travel as systemd spelled them: "failed" must not be folded
	// into "inactive", which is the distinction an operator reads the list for.
	byName := make(map[string]Unit, len(got))
	for _, unit := range got {
		byName[unit.Name] = unit
	}
	if unit := byName["postgresql.service"]; unit.ActiveState != "failed" || unit.SubState != "failed" {
		t.Errorf("postgresql.service = %+v, want failed/failed verbatim", unit)
	}
	if unit := byName["sshd.service"]; unit.ActiveState != "activating" || unit.SubState != "start" {
		t.Errorf("sshd.service = %+v, want activating/start verbatim", unit)
	}
}

// TestParseUnitsEnabledMapping pins the UnitFileState mapping: only the two
// enabled states start with the system, and "static" is false because it has no
// [Install] section rather than because it is misconfigured.
func TestParseUnitsEnabledMapping(t *testing.T) {
	cases := []struct {
		state string
		want  bool
	}{
		{state: "enabled", want: true},
		{state: "enabled-runtime", want: true},
		{state: "static", want: false},
		{state: "disabled", want: false},
		{state: "masked", want: false},
		{state: "masked-runtime", want: false},
		{state: "indirect", want: false},
		{state: "generated", want: false},
		{state: "transient", want: false},
		{state: "", want: false},
		{state: "ENABLED", want: false},
	}
	for _, tc := range cases {
		t.Run("state_"+tc.state, func(t *testing.T) {
			block := fmt.Sprintf("Id=unit.service\nActiveState=active\nSubState=running\nUnitFileState=%s\n", tc.state)
			units := parseUnits([]byte(block))
			if len(units) != 1 {
				t.Fatalf("parseUnits(%q) = %+v, want one unit", block, units)
			}
			if units[0].Enabled != tc.want {
				t.Errorf("UnitFileState %q => Enabled = %v, want %v", tc.state, units[0].Enabled, tc.want)
			}
		})
	}
}

// TestParseUnitsBlockBoundaries checks the two ways a unit block ends: a blank
// line, and the next Id= line for an answer printed without blank separators.
func TestParseUnitsBlockBoundaries(t *testing.T) {
	cases := []struct {
		name string
		out  string
		want []Unit
	}{
		{
			name: "blank separated",
			out: "Id=b.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n\n" +
				"Id=a.service\nActiveState=inactive\nSubState=dead\nUnitFileState=disabled\n",
			want: []Unit{
				{Name: "a.service", ActiveState: "inactive", SubState: "dead", Enabled: false},
				{Name: "b.service", ActiveState: "active", SubState: "running", Enabled: true},
			},
		},
		{
			name: "no blank separators",
			out: "Id=b.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n" +
				"Id=a.service\nActiveState=inactive\nSubState=dead\nUnitFileState=disabled\n",
			want: []Unit{
				{Name: "a.service", ActiveState: "inactive", SubState: "dead", Enabled: false},
				{Name: "b.service", ActiveState: "active", SubState: "running", Enabled: true},
			},
		},
		{
			name: "whitespace-only separator",
			out: "Id=a.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n \t \n" +
				"Id=b.service\nActiveState=active\nSubState=running\nUnitFileState=static\n",
			want: []Unit{
				{Name: "a.service", ActiveState: "active", SubState: "running", Enabled: true},
				{Name: "b.service", ActiveState: "active", SubState: "running", Enabled: false},
			},
		},
		{
			name: "crlf line endings",
			out:  "Id=crlf.service\r\nActiveState=active\r\nSubState=running\r\nUnitFileState=enabled\r\n",
			want: []Unit{{Name: "crlf.service", ActiveState: "active", SubState: "running", Enabled: true}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseUnits([]byte(tc.out))
			if !slices.Equal(got, tc.want) {
				t.Errorf("parseUnits = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestParseUnitsMalformedInput checks that damaged output degrades into fewer
// units rather than a panic or an error: a truncated block, a block with no Id,
// a junk line, an empty answer and non key-value text.
func TestParseUnitsMalformedInput(t *testing.T) {
	cases := []struct {
		name string
		out  string
		want []Unit
	}{
		{name: "empty", out: "", want: []Unit{}},
		{name: "not key value", out: "systemctl: unrecognised option\n\n", want: []Unit{}},
		{name: "block without id", out: "ActiveState=active\nSubState=running\nUnitFileState=enabled\n", want: []Unit{}},
		{name: "empty id", out: "Id=\nActiveState=active\nSubState=running\n\n", want: []Unit{}},
		{
			name: "truncated block with no trailing newline",
			out:  "Id=nginx.service\nActiveState=active\n",
			want: []Unit{{Name: "nginx.service", ActiveState: "active"}},
		},
		{
			name: "junk line inside a block",
			out:  "Id=x.service\nthis line has no equals sign\nActiveState=failed\nSubState=failed\nUnitFileState=disabled\n",
			want: []Unit{{Name: "x.service", ActiveState: "failed", SubState: "failed", Enabled: false}},
		},
		{
			name: "properties before any id are dropped",
			out: "ActiveState=active\nSubState=running\n\n" +
				"Id=a.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n",
			want: []Unit{{Name: "a.service", ActiveState: "active", SubState: "running", Enabled: true}},
		},
		{
			name: "non service block between service blocks",
			out: "Id=a.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n\n" +
				"Id=var.mount\nActiveState=active\nSubState=mounted\nUnitFileState=generated\n\n" +
				"Id=z.service\nActiveState=inactive\nSubState=dead\nUnitFileState=disabled\n",
			want: []Unit{
				{Name: "a.service", ActiveState: "active", SubState: "running", Enabled: true},
				{Name: "z.service", ActiveState: "inactive", SubState: "dead", Enabled: false},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseUnits([]byte(tc.out))
			if got == nil {
				t.Fatal("parseUnits = nil, want a non-nil slice")
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("parseUnits = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestParseUnitsCapsAtMaxReportUnits feeds 1000 blocks through the parser and
// checks the cut: at most maxReportUnits units, the alphabetically first ones,
// still sorted (plan N2's bounded payload).
func TestParseUnitsCapsAtMaxReportUnits(t *testing.T) {
	var b strings.Builder
	for i := range 1000 {
		fmt.Fprintf(&b, "Id=unit-%04d.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n\n", i)
	}

	got := parseUnits([]byte(b.String()))
	if len(got) != maxReportUnits {
		t.Fatalf("parseUnits returned %d units for 1000 blocks, want the cap %d", len(got), maxReportUnits)
	}
	if got[0].Name != "unit-0000.service" {
		t.Errorf("first unit = %q, want unit-0000.service", got[0].Name)
	}
	if last := fmt.Sprintf("unit-%04d.service", maxReportUnits-1); got[len(got)-1].Name != last {
		t.Errorf("last unit = %q, want %q", got[len(got)-1].Name, last)
	}
	if !slices.IsSortedFunc(got, func(a, b Unit) int { return strings.Compare(a.Name, b.Name) }) {
		t.Error("parseUnits output is not sorted by name")
	}
}

// TestParseUnitsOverlongLineEndsParse checks the line cap: a single enormous
// line ends the scan with the units read before it kept, no panic and no error
// to propagate — the section degrades instead of failing the collection.
func TestParseUnitsOverlongLineEndsParse(t *testing.T) {
	out := "Id=first.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n\n" +
		"Id=second.service\nActiveState=active\nSubState=" + strings.Repeat("x", maxSystemctlLineBytes*2) + "\n\n" +
		"Id=third.service\nActiveState=active\nSubState=running\nUnitFileState=enabled\n"

	got := parseUnits([]byte(out))
	if len(got) != 1 {
		t.Fatalf("parseUnits = %+v, want only the unit read before the overlong line", got)
	}
	if got[0].Name != "first.service" {
		t.Errorf("parseUnits kept %q, want first.service", got[0].Name)
	}
}

// TestUnitJSONKeys pins the wire shape the backend reads: name, active_state,
// sub_state and enabled, and nothing else.
func TestUnitJSONKeys(t *testing.T) {
	payload, err := json.Marshal([]Unit{{
		Name:        "nginx.service",
		ActiveState: "active",
		SubState:    "running",
		Enabled:     true,
	}})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded []map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if len(decoded) != 1 {
		t.Fatalf("marshalled %d objects, want 1", len(decoded))
	}
	got := slices.Sorted(maps.Keys(decoded[0]))
	want := []string{"active_state", "enabled", "name", "sub_state"}
	if !slices.Equal(got, want) {
		t.Errorf("JSON keys = %v, want %v", got, want)
	}
	if decoded[0]["name"] != "nginx.service" || decoded[0]["enabled"] != true {
		t.Errorf("marshalled unit = %v, want name nginx.service and enabled true", decoded[0])
	}
}

// TestCollectCarriesUnitsAndDegradesSeparately runs the whole snapshot with the
// unit read wired to the recorded answer and then to a failing one: a
// successful read fills inventory.units, and a failed read leaves
// inventory.systemd true with an empty list (plan 0.4.3).
func TestCollectCarriesUnitsAndDegradesSeparately(t *testing.T) {
	t.Run("read succeeds", func(t *testing.T) {
		c := newSystemdCollector(t)
		c.runSystemctl = func(context.Context, string, ...string) ([]byte, error) {
			return []byte(recordedSystemctlShow), nil
		}

		snap, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if !snap.Inventory.Systemd {
			t.Error("inventory.systemd = false on a host whose probe found systemctl, want true")
		}
		if !slices.Equal(snap.Inventory.Units, wantRecordedUnits) {
			t.Errorf("inventory.units = %+v, want %+v", snap.Inventory.Units, wantRecordedUnits)
		}
	})

	t.Run("read fails", func(t *testing.T) {
		c := newSystemdCollector(t)
		c.runSystemctl = func(context.Context, string, ...string) ([]byte, error) {
			return nil, errors.New("exit status 1")
		}

		snap, err := c.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if !snap.Inventory.Systemd {
			t.Error("inventory.systemd = false after a failed unit read, want true: systemd exists, the read failed")
		}
		if snap.Inventory.Units == nil {
			t.Error("inventory.units = nil, want the empty slice Collect starts with")
		}
		if len(snap.Inventory.Units) != 0 {
			t.Errorf("inventory.units = %+v, want an empty list", snap.Inventory.Units)
		}
	})
}

// systemdHealthyProbe answers every health check as healthy without touching
// the network, so the Collect below dials nothing whatever services this build
// host happens to run.
func systemdHealthyProbe(_ context.Context, checks []probe.Check) []probe.Result {
	results := make([]probe.Result, len(checks))
	for i, check := range checks {
		results[i] = probe.Result{Name: check.Name, Status: probe.StatusOK}
	}
	return results
}

// TestCollectUnitsAbsentProbeReportsSystemdFalse covers plan 0.4.3's inventory
// flag for the branch every simulated host takes (plan 0.10.1): where the
// startup probe found no systemctl, Collect reports systemd: false with an
// empty unit list and never attempts the command. The other half — the probe
// succeeded, so inventory.systemd is true — is covered by
// TestCollectCarriesUnitsAndDegradesSeparately.
func TestCollectUnitsAbsentProbeReportsSystemdFalse(t *testing.T) {
	c, err := New(&config.Config{ReportInterval: config.Duration(30 * time.Second)}, Deps{
		Probe: systemdHealthyProbe,
		LookPath: func(string) (string, error) {
			return "", errors.New(`exec: "systemctl": executable file not found in $PATH`)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.SystemdAvailable() {
		t.Fatal("SystemdAvailable() = true after a failed probe, want false")
	}
	// Wired to fail the test if reached: the startup probe settled the answer,
	// so Collect must not issue the command (plan 0.4.3).
	c.runSystemctl = func(context.Context, string, ...string) ([]byte, error) {
		t.Error("Collect executed systemctl on a host whose probe found none")
		return nil, errors.New("systemctl must not run")
	}

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Inventory.Systemd {
		t.Error("inventory.systemd = true on a host whose probe found no systemctl, want false")
	}
	if snap.Inventory.Units == nil {
		t.Error("inventory.units = nil, want the empty slice Collect starts with so the report serialises []")
	}
	if len(snap.Inventory.Units) != 0 {
		t.Errorf("inventory.units = %+v, want an empty list", snap.Inventory.Units)
	}
}
