// This file needs no Docker daemon. The collector's whole container surface is
// the allowlisted ContainerLister.List interface, so every test either supplies
// a hand-written fake lister or points internal/docker's real client at a socket
// path that cannot exist. Nothing here dials a daemon, and nothing here can: the
// collector imports no Docker SDK at all (see
// TestCollectorPackageImportsNoDockerSDK), which is what keeps the seven-verb
// allowlist of plan 0.4.3 the only daemon surface the agent compiles.
package collector

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/docker"
	"github.com/fleetview/fleetview/agent/internal/probe"
)

// fakeLister is a hand-written ContainerLister: plan 0.10.1 rules out a mocking
// framework, and a struct holding the answer — or the failure — one List should
// produce covers everything these tests need, including the count of how often
// the inventory was asked for.
type fakeLister struct {
	containers []docker.Container
	err        error
	calls      int
}

func (f *fakeLister) List(_ context.Context) ([]docker.Container, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.containers, nil
}

// advancingClock is the Deps.Clock seam: a fixed base that each Advance moves,
// so a report's elapsed time is a number the test chose rather than the wall
// clock's.
type advancingClock struct {
	at time.Time
}

func (c *advancingClock) Now() time.Time { return c.at }

func (c *advancingClock) Advance(d time.Duration) { c.at = c.at.Add(d) }

// okProbe answers every health check as healthy without touching the network,
// so the services section of a Collect under test costs nothing and dials
// nothing.
func okProbe(_ context.Context, checks []probe.Check) []probe.Result {
	results := make([]probe.Result, len(checks))
	for i, check := range checks {
		results[i] = probe.Result{Name: check.Name, Status: probe.StatusOK}
	}
	return results
}

// noSystemctl is the Deps.LookPath seam of a host without systemd — the
// simulated hosts' shape (plan 0.10.1) — so no test shells out to systemctl.
func noSystemctl(string) (string, error) {
	return "", errors.New("systemctl is not on this host")
}

// TestCollectContainersFiltersToThisHostsContainers is the assertion the
// simulated fleet depends on: the three simulated hosts share one outer Docker
// daemon and each sets container_label_filter to fleetview.host=<name> (plan
// 0.10.1), so a client that reported every container must still yield only this
// host's own.
func TestCollectContainersFiltersToThisHostsContainers(t *testing.T) {
	lister := &fakeLister{containers: []docker.Container{
		{ID: "b", Name: "db", Labels: map[string]string{"fleetview.host": "sim-host-b"}},
		{ID: "a", Name: "web", Labels: map[string]string{"fleetview.host": "sim-host-a"}},
		{ID: "c", Name: "unlabelled"},
	}}

	got, runtimeErr, err := (&Collector{}).collectContainers(
		context.Background(),
		lister,
		labelFilterMatcher(map[string]string{"fleetview.host": "sim-host-a"}),
	)
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr = %q, want empty", runtimeErr)
	}
	if len(got) != 1 {
		t.Fatalf("containers = %d entries, want 1: %+v", len(got), got)
	}
	if got[0].Name != "web" || got[0].ID != "a" {
		t.Errorf("container = %s/%s, want web/a", got[0].Name, got[0].ID)
	}
	if lister.calls != 1 {
		t.Errorf("List called %d times, want 1", lister.calls)
	}

	// An empty filter is the documented real-host default: a host with its own
	// daemon reports every container on it (plan 0.4.2). The filter is applied
	// here as well as in internal/docker because the check is idempotent and it
	// defends against a client that forgets: three simulated hosts share one
	// outer daemon (plan 0.10.1), so a filter silently skipped would show one
	// host another host's containers.
	both, runtimeErr, err := (&Collector{}).collectContainers(
		context.Background(),
		&fakeLister{containers: []docker.Container{
			{ID: "b", Name: "db", Labels: map[string]string{"fleetview.host": "sim-host-b"}},
			{ID: "a", Name: "web", Labels: map[string]string{"fleetview.host": "sim-host-a"}},
		}},
		labelFilterMatcher(nil),
	)
	if err != nil {
		t.Fatalf("collectContainers with an empty filter: unexpected error: %v", err)
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr with an empty filter = %q, want empty", runtimeErr)
	}
	if len(both) != 2 {
		t.Fatalf("containers with an empty filter = %d entries, want both: %+v", len(both), both)
	}
}

// TestCollectContainersCopiesEveryField checks the docker.Container →
// report Container mapping the backend reads: identity, image and digest, the
// two state strings, the ports, the labels and the compose project.
func TestCollectContainersCopiesEveryField(t *testing.T) {
	original := map[string]string{
		"fleetview.host":             "sim-host-a",
		composeProjectLabel:          "fleetview-demo",
		"com.docker.compose.service": "web",
	}
	item := docker.Container{
		ID:          "9f1c2d",
		Name:        "web",
		Image:       "nginx:1.27",
		ImageDigest: "sha256:6a1b",
		State:       "running",
		Status:      "Up 3 hours",
		Ports: []docker.Port{
			{Private: 80, Public: 8080, Type: "tcp", IP: "0.0.0.0"},
			{Private: 443, Type: "tcp"},
		},
		Labels: original,
	}
	lister := &fakeLister{containers: []docker.Container{item}}

	got, _, err := (&Collector{}).collectContainers(context.Background(), lister, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("containers = %d entries, want 1", len(got))
	}
	c := got[0]
	if c.ID != item.ID || c.Name != item.Name || c.Image != item.Image || c.ImageDigest != item.ImageDigest {
		t.Errorf("identity fields = %+v, want %+v", c, item)
	}
	if c.State != "running" || c.Status != "Up 3 hours" {
		t.Errorf("state/status = %q/%q, want running/Up 3 hours", c.State, c.Status)
	}
	if c.ComposeProject != "fleetview-demo" {
		t.Errorf("ComposeProject = %q, want fleetview-demo", c.ComposeProject)
	}
	wantPorts := []ContainerPort{
		{PrivatePort: 80, PublicPort: 8080, Protocol: "tcp", IP: "0.0.0.0"},
		{PrivatePort: 443, PublicPort: 0, Protocol: "tcp", IP: ""},
	}
	if !slices.Equal(c.Ports, wantPorts) {
		t.Errorf("Ports = %+v, want %+v", c.Ports, wantPorts)
	}
	if !sameLabels(c.Labels, original) {
		t.Errorf("Labels = %v, want %v", c.Labels, original)
	}

	// The labels map in the snapshot is the collector's own, in both directions:
	// whoever holds the client's map cannot change the report, and whoever holds
	// the report cannot change the client's map.
	c.Labels["written-to-the-report"] = "1"
	if _, leaked := original["written-to-the-report"]; leaked {
		t.Error("the snapshot's labels alias the client's map")
	}
	original["written-to-the-client"] = "1"
	if _, leaked := c.Labels["written-to-the-client"]; leaked {
		t.Error("the snapshot's labels follow a later change to the client's map")
	}
}

// TestCollectContainersComposeProjectFallsBackToTheClientField pins both
// sources of a container's compose project: the label when the container
// carries it, and the client's ComposeProject field when it does not, with the
// label winning when the two disagree.
func TestCollectContainersComposeProjectFallsBackToTheClientField(t *testing.T) {
	lister := &fakeLister{containers: []docker.Container{
		{
			ID:             "a",
			Name:           "api",
			Labels:         map[string]string{"fleetview.host": "sim-host-a", composeProjectLabel: "from-the-label"},
			ComposeProject: "from-the-client-field",
		},
		{
			ID:             "b",
			Name:           "web",
			Labels:         map[string]string{"fleetview.host": "sim-host-a"},
			ComposeProject: "fleetview-demo",
		},
	}}

	got, _, err := (&Collector{}).collectContainers(context.Background(), lister, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("containers = %d entries, want 2", len(got))
	}
	// Sorted by name: api, then web.
	if got[0].Name != "api" || got[0].ComposeProject != "from-the-label" {
		t.Errorf("container %q ComposeProject = %q, want from-the-label: the label outranks the client field",
			got[0].Name, got[0].ComposeProject)
	}
	if got[1].Name != "web" || got[1].ComposeProject != "fleetview-demo" {
		t.Errorf("container %q ComposeProject = %q, want fleetview-demo: the client field is the fallback when the label is absent",
			got[1].Name, got[1].ComposeProject)
	}
}

// TestCollectContainersNeverEmitsNilCollections pins the two JSON shapes the
// backend validates: labels as a dict and ports as a list, both present even
// when the daemon reported nothing.
func TestCollectContainersNeverEmitsNilCollections(t *testing.T) {
	lister := &fakeLister{containers: []docker.Container{{ID: "x", Name: "bare"}}}

	got, _, err := (&Collector{}).collectContainers(context.Background(), lister, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("containers = %d entries, want 1", len(got))
	}
	if got[0].Labels == nil {
		t.Error("Labels = nil, want an empty map")
	}
	if len(got[0].Labels) != 0 {
		t.Errorf("Labels = %v, want an empty map for a container with no labels", got[0].Labels)
	}
	if got[0].Ports == nil {
		t.Error("Ports = nil, want an empty slice")
	}
	if got[0].ComposeProject != "" {
		t.Errorf("ComposeProject = %q, want empty for a container started outside compose", got[0].ComposeProject)
	}

	// The wire shape the backend validates: a dict and a list, never null.
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"labels":{}`) {
		t.Errorf("payload = %s, want labels as an empty object", raw)
	}
	if !strings.Contains(string(raw), `"ports":[]`) {
		t.Errorf("payload = %s, want ports as an empty list", raw)
	}
}

// TestCollectContainersSortsByNameThenID makes two reports of an unchanged host
// compare equal whatever order the daemon listed its containers in.
func TestCollectContainersSortsByNameThenID(t *testing.T) {
	lister := &fakeLister{containers: []docker.Container{
		{ID: "z9", Name: "web"},
		{ID: "b2", Name: "api"},
		{ID: "a1", Name: "api"},
	}}

	got, _, err := (&Collector{}).collectContainers(context.Background(), lister, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	want := []string{"api/a1", "api/b2", "web/z9"}
	names := make([]string, 0, len(got))
	for _, c := range got {
		names = append(names, c.Name+"/"+c.ID)
	}
	if !slices.Equal(names, want) {
		t.Errorf("order = %v, want %v", names, want)
	}
}

// TestCollectContainersCapsAtMaxReportContainers pins the container family's
// bound (plan 0.1.1, N2): a host with more containers than the ceiling reports
// the alphabetically first maxReportContainers, sorted by name then id,
// whatever order the daemon listed them in.
func TestCollectContainersCapsAtMaxReportContainers(t *testing.T) {
	// Built out of name order, and with two containers sharing the name that
	// straddles the cut — id-255-a sorting in and id-255-b out — so the sort
	// before the cut is what decides the result, not the daemon's listing
	// order. Eight containers sit past the ceiling in all.
	listed := make([]docker.Container, 0, maxReportContainers+8)
	for i := maxReportContainers - 2; i >= 0; i-- {
		listed = append(listed, docker.Container{
			ID:   fmt.Sprintf("id-%03d", i),
			Name: fmt.Sprintf("container-%03d", i),
		})
	}
	for _, id := range []string{"id-255-b", "id-255-a"} {
		listed = append(listed, docker.Container{ID: id, Name: "container-255"})
	}
	for i := maxReportContainers + 6; i >= maxReportContainers; i-- {
		listed = append(listed, docker.Container{
			ID:   fmt.Sprintf("id-%03d", i),
			Name: fmt.Sprintf("container-%03d", i),
		})
	}
	if len(listed) != maxReportContainers+8 {
		t.Fatalf("fixture = %d containers, want %d", len(listed), maxReportContainers+8)
	}

	got, runtimeErr, err := (&Collector{}).collectContainers(
		context.Background(),
		&fakeLister{containers: listed},
		labelFilterMatcher(nil),
	)
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr = %q, want empty", runtimeErr)
	}
	if len(got) != maxReportContainers {
		t.Fatalf("containers = %d entries, want the list cut at %d", len(got), maxReportContainers)
	}
	if got[0].Name != "container-000" || got[0].ID != "id-000" {
		t.Errorf("first container = %s/%s, want container-000/id-000", got[0].Name, got[0].ID)
	}
	if last := got[len(got)-1]; last.Name != "container-255" || last.ID != "id-255-a" {
		t.Errorf("last container = %s/%s, want container-255/id-255-a: the cut keeps the sorted head",
			last.Name, last.ID)
	}
	if !slices.IsSortedFunc(got, func(a, b Container) int {
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	}) {
		t.Error("collectContainers output is not sorted by name then id")
	}
	for _, c := range got {
		if c.ID == "id-255-b" || c.ID == "id-262" {
			t.Errorf("container %s/%s sorts past the cut but is in the result", c.Name, c.ID)
		}
	}
}

// TestCollectContainersMarshalIsStableAcrossCalls pins the reason for the sort:
// two reports of an unchanged host must serialise to the same bytes whatever
// order the daemon listed its containers in, so a diff of two reports shows only
// what actually changed.
func TestCollectContainersMarshalIsStableAcrossCalls(t *testing.T) {
	forwards := []docker.Container{
		{ID: "z9", Name: "web", State: "running"},
		{ID: "b2", Name: "api", State: "running"},
		{ID: "a1", Name: "api", State: "exited"},
	}
	backwards := []docker.Container{forwards[2], forwards[1], forwards[0]}

	first, _, err := (&Collector{}).collectContainers(
		context.Background(),
		&fakeLister{containers: forwards},
		labelFilterMatcher(nil),
	)
	if err != nil {
		t.Fatalf("first collectContainers: %v", err)
	}
	second, _, err := (&Collector{}).collectContainers(
		context.Background(),
		&fakeLister{containers: backwards},
		labelFilterMatcher(nil),
	)
	if err != nil {
		t.Fatalf("second collectContainers: %v", err)
	}

	firstJSON, err := json.Marshal(first)
	if err != nil {
		t.Fatalf("marshal first: %v", err)
	}
	secondJSON, err := json.Marshal(second)
	if err != nil {
		t.Fatalf("marshal second: %v", err)
	}
	if !bytes.Equal(firstJSON, secondJSON) {
		t.Errorf("two reports of one unchanged host differ:\n first = %s\nsecond = %s", firstJSON, secondJSON)
	}
}

// TestCollectContainersEmptyAnswerIsAnEmptySlice checks the return is [] and
// never null when the daemon answered with no containers.
func TestCollectContainersEmptyAnswerIsAnEmptySlice(t *testing.T) {
	got, runtimeErr, err := (&Collector{}).collectContainers(context.Background(), &fakeLister{}, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr = %q, want empty", runtimeErr)
	}
	if got == nil {
		t.Fatal("containers = nil, want an empty slice")
	}
	if len(got) != 0 {
		t.Errorf("containers = %d entries, want 0", len(got))
	}
}

// TestCollectContainersWithoutDockerConfigured covers a host that has no Docker
// at all: an empty list and, crucially, no runtime_unavailable marker — the
// operator has to be able to tell "not configured" from "configured but
// unreachable" (plan 0.3.3).
func TestCollectContainersWithoutDockerConfigured(t *testing.T) {
	got, runtimeErr, err := (&Collector{}).collectContainers(context.Background(), nil, labelFilterMatcher(nil))
	if err != nil {
		t.Fatalf("collectContainers: unexpected error: %v", err)
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr = %q, want empty when no Docker is configured", runtimeErr)
	}
	if len(got) != 0 {
		t.Errorf("containers = %d entries, want 0", len(got))
	}
	if got == nil {
		t.Error("containers = nil, want an empty slice")
	}
}

// TestCollectContainersNilMatcherIsAnError covers the one failure that stays an
// error: a nil predicate is this package's own misuse, not a fact about the
// host, and cannot be degraded into a truthful report.
func TestCollectContainersNilMatcherIsAnError(t *testing.T) {
	lister := &fakeLister{containers: []docker.Container{{ID: "a", Name: "web"}}}

	got, runtimeErr, err := (&Collector{}).collectContainers(context.Background(), lister, nil)
	if err == nil {
		t.Fatal("collectContainers with a nil matcher: err = nil, want an error")
	}
	if runtimeErr != "" {
		t.Errorf("runtimeErr = %q, want empty alongside the error", runtimeErr)
	}
	if len(got) != 0 || got == nil {
		t.Errorf("containers = %v, want an empty non-nil slice", got)
	}
	if lister.calls != 0 {
		t.Errorf("List called %d times, want 0 when the call is refused before it is made", lister.calls)
	}
}

// TestCollectContainersDegradesOnDaemonFailure covers every failure a List can
// produce: an unreachable socket, a daemon that answered with an error and a
// cancelled read. All three leave the list empty, set the marker and return no
// error, so the report carries its other families (plan 0.3.3).
func TestCollectContainersDegradesOnDaemonFailure(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "socket unreachable",
			err: &docker.Error{
				Code: docker.CodeRuntimeUnavailable,
				Verb: docker.VerbContainerList,
				Err:  errors.New("dial unix /var/run/docker.sock: connect: no such file or directory"),
			},
		},
		{
			name: "daemon answered with an error",
			err: &docker.Error{
				Code: docker.CodeDaemonError,
				Verb: docker.VerbContainerList,
				Err:  errors.New("500 Internal Server Error"),
			},
		},
		{
			name: "read cancelled",
			err:  context.Canceled,
		},
		{
			name: "plain error from the lister",
			err:  errors.New("daemon exploded"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lister := &fakeLister{err: tc.err}

			got, runtimeErr, err := (&Collector{}).collectContainers(context.Background(), lister, labelFilterMatcher(nil))
			if err != nil {
				t.Fatalf("collectContainers: unexpected error: %v", err)
			}
			if runtimeErr != string(docker.CodeRuntimeUnavailable) {
				t.Errorf("runtimeErr = %q, want %q", runtimeErr, docker.CodeRuntimeUnavailable)
			}
			if got == nil || len(got) != 0 {
				t.Errorf("containers = %v, want an empty non-nil slice", got)
			}
		})
	}
}

// TestCollectDegradesWhenTheDockerDaemonIsUnreachable is the headline check
// (plan 0.3.3): with the container runtime gone the snapshot still carries
// every other family, the host's identity and the runtime_unavailable marker,
// and Collect returns no error at all.
func TestCollectDegradesWhenTheDockerDaemonIsUnreachable(t *testing.T) {
	// The configured check makes the services section deterministic: a process
	// check naming nginx attaches to the catalogue's nginx row whatever this
	// machine happens to be running, and okProbe answers it without a dial.
	cfg := &config.Config{
		ReportInterval: config.Duration(30 * time.Second),
		ServiceChecks: []config.ServiceCheck{
			{ID: "1", Name: "nginx present", Kind: probe.KindProcess, Target: "nginx"},
		},
	}
	lister := &fakeLister{err: &docker.Error{
		Code: docker.CodeRuntimeUnavailable,
		Verb: docker.VerbContainerList,
		Err:  errors.New("dial unix /var/run/docker.sock: connect: connection refused"),
	}}
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(cfg, snapshotCounterDeps(Deps{
		Containers: lister,
		Probe:      okProbe,
		Clock:      clock.Now,
		LookPath:   noSystemctl,
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// The first collection has no counters to compare against, so the CPU and
	// network families are zero on it by design (see collectCPU and collectNet):
	// the second report is the one that shows those families still being
	// measured, from the counters snapshotCounterDeps injects, while the
	// container surface is marked unavailable.
	if _, err := c.Collect(context.Background()); err != nil {
		t.Fatalf("first Collect: %v", err)
	}
	clock.Advance(30 * time.Second)

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect returned an error for an unreachable daemon: %v", err)
	}
	assertFullSnapshotWithContainerFailure(t, snap)
	if lister.calls != 2 {
		t.Errorf("List called %d times, want once per report", lister.calls)
	}
}

// assertFullSnapshotWithContainerFailure pins what a report still carries when
// its Docker daemon could not be reached (plan 0.3.3): the runtime_unavailable
// marker on an empty container list, and every other section still populated —
// the host's identity, the four metric families and the discovered services.
// It is the assertion of plan 0.11.1's validation step 4, shared by the fake
// lister and the real client pointed at a socket that is not there.
func assertFullSnapshotWithContainerFailure(t *testing.T, snap Snapshot) {
	t.Helper()
	if snap.Inventory.ContainerRuntimeError != string(docker.CodeRuntimeUnavailable) {
		t.Errorf("inventory.container_runtime_error = %q, want %q", snap.Inventory.ContainerRuntimeError, docker.CodeRuntimeUnavailable)
	}
	if snap.Inventory.Containers == nil || len(snap.Inventory.Containers) != 0 {
		t.Errorf("inventory.containers = %v, want an empty non-nil slice", snap.Inventory.Containers)
	}
	if snap.Inventory.Hostname == "" {
		t.Error("inventory.hostname is empty, want the host's name")
	}
	if snap.Metrics.Mem.TotalBytes == 0 {
		t.Error("metrics.mem.total_bytes = 0, want the host's memory")
	}
	if len(snap.Metrics.Disk) == 0 {
		t.Error("metrics.disk is empty, want at least one filesystem")
	}
	if len(snap.Metrics.Net) == 0 {
		t.Error("metrics.net is empty, want at least one interface")
	}
	if busy := snap.Metrics.Cpu.UsageUser + snap.Metrics.Cpu.UsageSystem + snap.Metrics.Cpu.UsageIdle +
		snap.Metrics.Cpu.UsageIowait + snap.Metrics.Cpu.UsageSteal; busy <= 0 {
		t.Errorf("metrics.cpu = %+v, want at least one non-zero field", snap.Metrics.Cpu)
	}
	if len(snap.Services) == 0 {
		t.Fatal("services is empty, want the configured nginx check to produce a service")
	}
	found := false
	for _, service := range snap.Services {
		if service.Signature == "nginx" {
			found = true
		}
	}
	if !found {
		t.Errorf("services = %+v, want an nginx row", snap.Services)
	}
}

// TestCollectDegradesWhenTheDockerSocketIsAbsent runs the same path through
// internal/docker's real client pointed at a socket that does not exist. A host
// with no Docker installed is an ordinary host, not a failure: the client
// reports runtime_unavailable from its preflight stat (plan 0.3.3) instead of
// panicking or blocking, and the report still carries every other family.
func TestCollectDegradesWhenTheDockerSocketIsAbsent(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "absent.sock")
	cli, err := docker.New(config.Docker{SocketPath: socketPath})
	if err != nil {
		t.Fatalf("docker.New: %v", err)
	}
	if cli.SocketPath() != socketPath {
		t.Fatalf("SocketPath = %q, want %q", cli.SocketPath(), socketPath)
	}
	if _, err := cli.List(context.Background()); !docker.IsUnavailable(err) {
		t.Fatalf("List against an absent socket: err = %v, want runtime_unavailable", err)
	}

	cfg := &config.Config{
		ReportInterval: config.Duration(30 * time.Second),
		ServiceChecks: []config.ServiceCheck{
			{ID: "1", Name: "nginx present", Kind: probe.KindProcess, Target: "nginx"},
		},
	}
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(cfg, snapshotCounterDeps(Deps{
		Containers: cli,
		Probe:      okProbe,
		Clock:      clock.Now,
		LookPath:   noSystemctl,
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// The first collection establishes the CPU and network baselines from the
	// injected counters; the second is the report that carries measured rates
	// alongside the marker.
	if _, err := c.Collect(context.Background()); err != nil {
		t.Fatalf("first Collect: %v", err)
	}
	clock.Advance(30 * time.Second)

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect returned an error for an absent Docker socket: %v", err)
	}
	assertFullSnapshotWithContainerFailure(t, snap)
}

// TestCollectWithoutAListerReportsNoRuntimeError pins the third state of the
// container section: a host with no Docker configured at all. The report carries
// containers: [] and no marker, so an operator can tell it from a host whose
// daemon is configured but unreachable (plan 0.3.3).
func TestCollectWithoutAListerReportsNoRuntimeError(t *testing.T) {
	cfg := &config.Config{ReportInterval: config.Duration(30 * time.Second)}
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(cfg, Deps{Probe: okProbe, Clock: clock.Now, LookPath: noSystemctl})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Inventory.ContainerRuntimeError != "" {
		t.Errorf("inventory.container_runtime_error = %q, want empty when no Docker is configured", snap.Inventory.ContainerRuntimeError)
	}
	if snap.Inventory.Containers == nil || len(snap.Inventory.Containers) != 0 {
		t.Errorf("inventory.containers = %v, want an empty non-nil slice", snap.Inventory.Containers)
	}
}

// TestCollectCarriesTheFilteredContainerList runs the same path with a daemon
// that answers: the report carries this host's containers, filtered by the
// configured label filter, and no runtime marker.
func TestCollectCarriesTheFilteredContainerList(t *testing.T) {
	cfg := &config.Config{
		ReportInterval: config.Duration(30 * time.Second),
		Docker:         config.Docker{ContainerLabelFilter: "fleetview.host=sim-host-a"},
	}
	lister := &fakeLister{containers: []docker.Container{
		{ID: "b", Name: "db", Labels: map[string]string{"fleetview.host": "sim-host-b"}},
		{ID: "a", Name: "web", State: "running", Labels: map[string]string{"fleetview.host": "sim-host-a"}},
	}}
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(cfg, Deps{
		Containers: lister,
		Probe:      okProbe,
		Clock:      clock.Now,
		LookPath:   noSystemctl,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Inventory.ContainerRuntimeError != "" {
		t.Errorf("inventory.container_runtime_error = %q, want empty for a daemon that answered", snap.Inventory.ContainerRuntimeError)
	}
	if len(snap.Inventory.Containers) != 1 || snap.Inventory.Containers[0].Name != "web" {
		t.Errorf("inventory.containers = %+v, want only this host's web container", snap.Inventory.Containers)
	}
}

// TestContainerLabelMatcherReadsTheConfiguredFilter covers the config side: the
// "k=v,k2=v2" string is parsed through config.Docker.Allowlist, an empty filter
// matches the whole daemon and a filter that cannot be parsed matches nothing.
func TestContainerLabelMatcherReadsTheConfiguredFilter(t *testing.T) {
	cases := []struct {
		name   string
		filter string
		labels map[string]string
		want   bool
	}{
		{
			name:   "empty filter matches the whole daemon",
			filter: "",
			labels: map[string]string{"fleetview.host": "sim-host-a"},
			want:   true,
		},
		{
			name:   "empty filter matches a container with no labels",
			filter: "",
			labels: nil,
			want:   true,
		},
		{
			name:   "configured pair matches",
			filter: "fleetview.host=sim-host-a",
			labels: map[string]string{"fleetview.host": "sim-host-a", "role": "web"},
			want:   true,
		},
		{
			name:   "another host's container is refused",
			filter: "fleetview.host=sim-host-a",
			labels: map[string]string{"fleetview.host": "sim-host-b"},
			want:   false,
		},
		{
			name:   "a container with no labels is refused by a configured filter",
			filter: "fleetview.host=sim-host-a",
			labels: nil,
			want:   false,
		},
		{
			name:   "every configured pair is required",
			filter: "fleetview.host=sim-host-a, role=web",
			labels: map[string]string{"fleetview.host": "sim-host-a", "role": "db"},
			want:   false,
		},
		{
			name:   "unparsable filter matches nothing",
			filter: "novalue",
			labels: map[string]string{"fleetview.host": "sim-host-a"},
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Collector{cfg: &config.Config{Docker: config.Docker{ContainerLabelFilter: tc.filter}}}
			if got := c.containerLabelMatcher()(tc.labels); got != tc.want {
				t.Errorf("match(%v) with filter %q = %t, want %t", tc.labels, tc.filter, got, tc.want)
			}
		})
	}

	// A Collector with no configuration at all still answers: the whole daemon.
	if got := (&Collector{}).containerLabelMatcher()(map[string]string{"k": "v"}); !got {
		t.Error("a Collector with no configuration matched nothing, want the whole daemon")
	}
}

// TestLabelFilterMatcherOwnsItsInput pins the copy: the caller's map cannot
// change what an already-built predicate matches.
func TestLabelFilterMatcherOwnsItsInput(t *testing.T) {
	pairs := map[string]string{"fleetview.host": "sim-host-a"}
	match := labelFilterMatcher(pairs)
	pairs["fleetview.host"] = "sim-host-b"

	if !match(map[string]string{"fleetview.host": "sim-host-a"}) {
		t.Error("the predicate followed a change to the caller's map, want the set it was built with")
	}
}

// TestLabelFilterMatcherRefusesALabelLessContainer pins the other half of a
// configured filter: a required pair can never be satisfied by a container
// that carries no labels at all, whether the map is nil or empty (plan 0.4.3:
// a filter must never widen what a host reports).
func TestLabelFilterMatcherRefusesALabelLessContainer(t *testing.T) {
	match := labelFilterMatcher(map[string]string{"k": "v"})
	if match(nil) {
		t.Error("match(nil) = true, want false under a configured filter")
	}
	if match(map[string]string{}) {
		t.Error("match(empty) = true, want false under a configured filter")
	}
	if !match(map[string]string{"k": "v"}) {
		t.Error("match(k=v) = false, want true for the configured pair")
	}
}

// TestContainerMarshalsTheWireKeys pins the JSON contract the backend's
// InventoryBlock reads. The port object carries its protocol under "type",
// which is the key internal/collector's ContainerPort declares and the dashboard
// and app.schemas.containers.ContainerPort both read; it is also what
// internal/docker's Port marshals under, so a port reads the same in a report
// and on the control channel.
func TestContainerMarshalsTheWireKeys(t *testing.T) {
	raw, err := json.Marshal([]Container{{
		ID:             "9f1c2d",
		Name:           "web",
		Image:          "nginx:1.27",
		ImageDigest:    "sha256:6a1b",
		State:          "running",
		Status:         "Up 3 hours",
		Ports:          []ContainerPort{{PrivatePort: 80, PublicPort: 8080, Protocol: "tcp", IP: "0.0.0.0"}},
		Labels:         map[string]string{"fleetview.host": "sim-host-a"},
		ComposeProject: "fleetview-demo",
	}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded []map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded) != 1 {
		t.Fatalf("payload = %s, want one container", raw)
	}
	keys := sortedKeys(decoded[0])
	want := []string{"compose_project", "id", "image", "image_digest", "labels", "name", "ports", "state", "status"}
	if !slices.Equal(keys, want) {
		t.Errorf("container keys = %v, want %v", keys, want)
	}

	ports, ok := decoded[0]["ports"].([]any)
	if !ok || len(ports) != 1 {
		t.Fatalf("ports = %v, want one port object", decoded[0]["ports"])
	}
	port, ok := ports[0].(map[string]any)
	if !ok {
		t.Fatalf("port = %v, want an object", ports[0])
	}
	wantPortKeys := []string{"ip", "private_port", "public_port", "type"}
	if got := sortedKeys(port); !slices.Equal(got, wantPortKeys) {
		t.Errorf("port keys = %v, want %v", got, wantPortKeys)
	}
}

// TestCollectorPackageImportsNoDockerSDK is the mechanical form of the rule in
// this file's header: the collector reaches a Docker daemon only through
// internal/docker's ContainerLister, so no file of this package may import the
// Docker SDK itself (plan 0.4.3). A second import here would be a second,
// unallowlisted way to reach the daemon.
func TestCollectorPackageImportsNoDockerSDK(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package directory: %v", err)
	}
	// The needle is assembled from its two halves so that a grep of the
	// repository for the SDK's import path finds only files that really import
	// it, and not this check.
	sdkPath := strings.Join([]string{"moby", "moby"}, "/")

	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, spec := range file.Imports {
			path := strings.Trim(spec.Path.Value, `"`)
			if strings.Contains(path, sdkPath) {
				t.Errorf("%s imports %q, want the daemon reachable only through internal/docker", name, path)
			}
		}
	}
}

// sortedKeys returns a map's keys in ascending order for comparison.
func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// sameLabels reports whether two label maps hold the same pairs.
func sameLabels(got, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if gotValue, ok := got[key]; !ok || gotValue != value {
			return false
		}
	}
	return true
}
