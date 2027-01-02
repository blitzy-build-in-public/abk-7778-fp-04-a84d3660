// Systemd unit state: the read of `systemctl show` behind the inventory's unit
// list, and the runner that issues it.
//
// The plan fixes this file's contract in plan 0.4.3. The agent probes for
// systemctl once at startup — that probe lives beside the Collector in
// snapshot.go, because New performs it and SystemdAvailable answers from the
// cached verdict — and where systemd is absent the inventory reports
// systemd: false with an empty unit list. The verdict is shared:
// internal/channel's deploy runner reads SystemdAvailable so a
// service_kind=systemd target fails with systemd_unavailable before any git
// work.
//
// No shell is involved anywhere in this path (plan 0.4.3). The command is one
// fixed argv array whose every element is a constant of this file, so no
// request payload, unit name, host name or path can reach the command line; and
// the parse is a pure function over the bytes that command printed, which is
// what makes the systemd branch testable on a machine that has no systemd —
// the simulated hosts are containers without it (plan 0.10.1).

package collector

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
)

// The bounds and the one invocation this file fixes.
const (
	// maxReportUnits bounds the systemd unit list, which is sorted by name
	// before the cut. A typical Linux host runs a few dozen service units; 512
	// is far above that and still bounds the payload a compromised or
	// pathological host can make the agent serialise every 30 seconds.
	maxReportUnits = 512

	// maxSystemctlLineBytes caps one scanned line of `systemctl show` output.
	// The four properties requested below are short — a unit id and three state
	// words — so a line past this is a corrupted or hostile answer, and the
	// agent runs under a 50 MB resident-set ceiling (plan 0.1.1, N2) that a
	// single unterminated line would otherwise be able to eat.
	maxSystemctlLineBytes = 4096

	// systemctlShowProperties is the property list requested from
	// `systemctl show`: the unit's id, its two states and its enablement.
	// Asking for exactly these four keeps the answer small and its parse total
	// — no field is inferred from a missing line.
	systemctlShowProperties = "Id,ActiveState,SubState,UnitFileState"
)

// Unit is one systemd service unit's state, as `systemctl show` reports it.
//
// Name is the unit id ("nginx.service") and is the identity the report and the
// backend's services table key on. ActiveState and SubState are systemd's own
// spellings — "active", "inactive", "failed", "activating", "reloading" — kept
// verbatim: services[].state and the dashboard show them, and normalising
// "failed" to "inactive" here would erase the one distinction an operator
// opens the unit list to find.
//
// Enabled is true only for a unit that starts with the system: "enabled" and
// "enabled-runtime" in systemd's UnitFileState. "static" has no [Install]
// section to enable and is legitimately not enable-able rather than
// misconfigured, and "disabled", "masked", "indirect" and an empty state do not
// start with the system, so all of those read as false here.
type Unit struct {
	Name        string `json:"name"`
	ActiveState string `json:"active_state"`
	SubState    string `json:"sub_state"`
	Enabled     bool   `json:"enabled"`
}

// systemctlRunner executes one systemctl invocation and returns its stdout.
// It is the seam collectUnits takes so a test can hand it a recorded
// `systemctl show` answer on a machine with no systemd, which is the only way
// the systemd branch is covered here (plan 0.10.1).
type systemctlRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

// collectUnits reads the host's systemd service units.
//
// On a host whose startup probe found no systemctl it returns an empty list
// without calling run at all. That is the branch the three simulated hosts take
// (plan 0.10.1): the answer cannot change while the host is up, so an exec
// attempt would only fail — and write a journal line describing the failure
// every 30 seconds — to re-learn what the probe already settled.
//
// The command is `systemctl show --all --type=service --property=... --no-pager`
// with an argv array and no shell (plan 0.4.3). Each flag earns its place:
// --all includes the inactive and failed units an operator is looking for,
// --type=service keeps targets, mounts and sockets out of the answer,
// --no-pager stops systemctl piping through a pager it has no terminal for, and
// --property= names exactly the four fields the report carries. A host whose
// systemctl rejects one of those flags fails here and degrades the section; the
// argv is deliberately not a fallback chain, because an invocation that varies
// itself to fit the answer is the shape plan 0.4.3 rules out.
//
// The returned slice is always non-nil, so an empty unit list serialises as []
// and never as null.
func (c *Collector) collectUnits(ctx context.Context, run systemctlRunner) ([]Unit, error) {
	// No separate c == nil check: SystemdAvailable is nil-safe and answers
	// false for a nil receiver, so a nil Collector carries no probe verdict and
	// takes this same empty-list branch.
	if !c.SystemdAvailable() {
		return []Unit{}, nil
	}
	if run == nil {
		run = c.execSystemctl
	}
	out, err := run(ctx, "systemctl",
		"show",
		"--all",
		"--type=service",
		"--property="+systemctlShowProperties,
		"--no-pager",
	)
	if err != nil {
		return nil, fmt.Errorf("collect units: %w", err)
	}
	return parseUnits(out), nil
}

// parseUnits turns the output of that one `systemctl show` call into units.
//
// The answer is blocks of Key=Value lines, one block per unit, separated by a
// blank line; a block also ends at the next Id= line, so an answer missing its
// blank separators still parses. Only the four requested properties are read.
//
// Degradation is deliberate and total: a block without an Id is not a unit, a
// line without an '=' is ignored, a property a block does not carry leaves its
// field empty rather than inventing a value, and a block that is not a .service
// unit is dropped. Output that is not Key=Value blocks at all yields no units —
// the same empty list a host without systemd reports.
func parseUnits(out []byte) []Unit {
	units := make([]Unit, 0, 64)

	scanner := bufio.NewScanner(bytes.NewReader(out))
	// The token ceiling is what keeps a pathological answer from growing the
	// working set: a line past maxSystemctlLineBytes ends the scan with a
	// scanner error and is handled below.
	scanner.Buffer(nil, maxSystemctlLineBytes)

	var current *Unit
	flush := func() {
		if current != nil && isServiceUnit(current.Name) {
			units = append(units, *current)
		}
		current = nil
	}
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if strings.TrimSpace(line) == "" {
			flush()
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		if key == "Id" {
			flush()
			current = &Unit{Name: value}
			continue
		}
		if current == nil {
			continue
		}
		switch key {
		case "ActiveState":
			current.ActiveState = value
		case "SubState":
			current.SubState = value
		case "UnitFileState":
			current.Enabled = unitFileEnabled(value)
		}
	}
	// A scanner error ends the read, and the error is not propagated: a corrupt
	// answer degrades this section instead of failing the collection. The block
	// in progress is dropped rather than reported half-read, because the
	// properties that never arrived are unknown and a unit claiming an empty
	// active_state would read to every consumer as one that is not running. The
	// blocks completed before the error stand.
	if scanner.Err() == nil {
		flush()
	}

	// Sorted by name so two reports of the same host compare equal and the cut
	// below keeps the alphabetically first units rather than whichever order
	// systemd happened to print. The candidate list stays proportional to the
	// answer already in hand; the cut bounds what travels in the report.
	slices.SortFunc(units, func(a, b Unit) int { return strings.Compare(a.Name, b.Name) })
	if len(units) > maxReportUnits {
		units = units[:maxReportUnits]
	}
	return units
}

// isServiceUnit reports whether a unit id names a service unit. `--type=service`
// should already have excluded .device, .mount, .socket and .timer entries, but
// the check is repeated here because parseUnits is a pure function over
// whatever bytes it is handed — a systemctl that ignored --type, or a recorded
// fixture that carries one of those entries — and a mount or a socket in the
// list would reach the signature catalogue as if it were a service.
func isServiceUnit(name string) bool {
	return strings.HasSuffix(name, ".service")
}

// unitFileEnabled maps systemd's UnitFileState to the report's boolean. Only
// "enabled" and "enabled-runtime" mean the unit starts with the system:
// "static" has no [Install] section to enable, and "disabled", "masked",
// "indirect" and an empty state do not start.
func unitFileEnabled(state string) bool {
	switch state {
	case "enabled", "enabled-runtime":
		return true
	default:
		return false
	}
}

// execSystemctl is the production systemctlRunner: it runs the binary the
// startup probe resolved, with an argv array and no shell (plan 0.4.3). This is
// the only exec in the collector package — every element of the argv comes from
// collectUnits and is a constant of this file, so no request payload, unit name
// or path ever reaches the command line.
func (c *Collector) execSystemctl(ctx context.Context, name string, args ...string) ([]byte, error) {
	// No separate c == nil check: SystemdAvailable is nil-safe and answers
	// false for a nil receiver, so a nil Collector refuses here with the same
	// errSystemdUnavailable a host without systemctl gets.
	if !c.SystemdAvailable() {
		return nil, errSystemdUnavailable
	}
	binary := c.systemdPath
	if binary == "" {
		binary = name
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", binary, strings.Join(args, " "), err)
	}
	return out, nil
}

// errSystemdUnavailable is the reason the runner refuses on a host whose
// startup probe found no systemctl. It is a condition, not a failure of the
// command: the caller reports an empty unit list.
var errSystemdUnavailable = errors.New("collector: systemctl is not available on this host")
