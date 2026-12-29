// Package collector — docker_inventory.go is the report's container section.
//
// It answers the one container question a report carries: which containers does
// this host run, running and stopped (plan 0.4.2). Container state is never
// persisted — it is read live on every report, because a stored copy would be
// stale by the time it rendered (plan 0.4.4).
//
// Three rules shape the file.
//
// Only ContainerLister is reached. This file opens no Docker socket, constructs
// no client and names no daemon verb: the whole daemon surface compiled into
// the agent is internal/docker's seven-call allowlist (plan 0.4.3), and the one
// call made here is ContainerLister.List. Nothing in this file can widen it.
//
// A Docker failure degrades this section alone. A host whose daemon cannot be
// reached still reports CPU, memory, disk and network, and the dashboard shows
// "runtime unavailable" for its container surface instead of an empty panel
// (plan 0.3.3). That is why collectContainers answers with a marker rather than
// an error Collect would turn into a discarded report.
//
// The host's label filter is applied twice — once in internal/docker, where the
// policy lives, and once here, where the report is built. The check is
// idempotent, and it is what keeps a client implementation that forgot the
// filter from showing one simulated host another host's containers over the
// shared outer daemon (plan 0.10.1).
package collector

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/fleetview/fleetview/agent/internal/docker"
)

// composeProjectLabel is the label the Docker CLI stamps with the compose
// project a container belongs to. internal/docker already reads it into
// docker.Container.ComposeProject; this file reads it from the labels it copies
// as well, so the field is still right for a Container that arrived carrying
// only its labels.
const composeProjectLabel = "com.docker.compose.project"

// maxReportContainers bounds the container list a report carries.
//
// The ceiling is a memory and payload guard, not a policy: the agent runs on
// every production server under a 50 MB resident-set ceiling (plan 0.1.1, N2)
// and ships one report every 30 seconds (plan 0.4.2), while
// container_label_filter defaults to empty, meaning the whole host daemon
// (plan 0.4.2), so nothing else caps how many containers one report carries.
// The list is sorted by name then id before the cut, so the containers that
// survive it are the alphabetically first ones and the set does not change
// between two reports of an unchanged host. 256 sits between the 512-unit
// ceiling (systemd.go) and the 64-interface ceilings (snapshot.go) because a
// container row is the fattest per-entry type in the inventory: a labels map
// plus a ports slice on every entry.
const maxReportContainers = 256

// collectContainers builds the report's container list from the host's
// allowlisted inventory, and answers the one failure the wire has a code for.
//
// The three results are the whole contract:
//
//   - a nil lister means this host has no Docker configured. The report carries
//     containers: [] and no marker, because "not configured" and "configured but
//     unreachable" are different states and an operator needs to tell them
//     apart.
//   - a lister whose List fails — an unreachable socket, a daemon that answered
//     with an error, a permission denial, a cancelled read — yields an empty
//     list, the runtime_unavailable marker and no error: the rest of the host's
//     monitoring carries on (plan 0.3.3), and a report is never discarded over a
//     container read.
//   - the error result is reserved for this package's own misuse. A nil label
//     matcher is not a fact about the host and cannot be degraded into a
//     truthful report, so it is returned rather than hidden; Collect still keeps
//     the section from failing the whole snapshot.
//
// matchLabels receives each container's labels and reports whether that
// container is inside the host's filter. containerLabelMatcher builds it from
// the host's configuration.
func (c *Collector) collectContainers(
	ctx context.Context,
	lister ContainerLister,
	matchLabels func(map[string]string) bool,
) (containers []Container, runtimeErr string, err error) {
	if lister == nil {
		return []Container{}, "", nil
	}
	if matchLabels == nil {
		return []Container{}, "", errors.New("collector: container inventory: nil label matcher")
	}

	// Collect has already replaced a nil context with a background one, so this
	// helper takes the context it is given, as its sibling families do.
	listed, listErr := lister.List(ctx)
	if listErr != nil {
		// An unreachable socket arrives here as *docker.Error with Code
		// CodeRuntimeUnavailable, which docker.IsUnavailable classifies by type
		// (an errors.Is against docker.ErrRuntimeUnavailable) and never by
		// message text. It and every other List failure end at the same marker:
		// from the operator's side this host's container surface is unavailable
		// either way, and a daemon that answered with an error is no more
		// reportable than one that refused the connection. Nothing is logged
		// from this package — the caller's slog owns that.
		return []Container{}, string(docker.CodeRuntimeUnavailable), nil
	}

	out := make([]Container, 0, len(listed))
	for _, item := range listed {
		// Applied again here although internal/docker's List already applied it:
		// the check is idempotent, and it keeps the inventory correct if a
		// ContainerLister implementation ever forgets. The simulated hosts share
		// one outer daemon and rely on fleetview.host=<name> to see only their
		// own containers (plan 0.10.1), so a filter silently skipped would show
		// one host another host's containers.
		if !matchLabels(item.Labels) {
			continue
		}

		// The labels are copied into a map this package owns: the snapshot must
		// not be mutable through a holder of the client's map. A nil map becomes
		// an empty one because the backend types labels as a dict, and a null
		// would fail validation of the whole report.
		labels := maps.Clone(item.Labels)
		if labels == nil {
			labels = map[string]string{}
		}

		// The compose project comes from the label that carries it, falling back
		// to what the client reported for a Container that arrived with only its
		// labels set.
		project := labels[composeProjectLabel]
		if project == "" {
			project = item.ComposeProject
		}

		// Ports are copied into a slice this package owns for the same reason the
		// labels are copied into a map, and are never nil so the report carries []
		// rather than null.
		ports := make([]ContainerPort, 0, len(item.Ports))
		for _, port := range item.Ports {
			ports = append(ports, ContainerPort{
				PrivatePort: port.Private,
				PublicPort:  port.Public,
				Protocol:    port.Type,
				IP:          port.IP,
			})
		}

		out = append(out, Container{
			ID:             item.ID,
			Name:           item.Name,
			Image:          item.Image,
			ImageDigest:    item.ImageDigest,
			State:          item.State,
			Status:         item.Status,
			Ports:          ports,
			Labels:         labels,
			ComposeProject: project,
		})
	}

	// Sorted by name then id so two reports of an unchanged host compare equal
	// and a diff of two reports shows only what actually changed.
	slices.SortFunc(out, func(a, b Container) int {
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})

	// Cut after the sort, so the containers kept are the alphabetically first
	// ones rather than whichever the daemon happened to list first.
	if len(out) > maxReportContainers {
		out = out[:maxReportContainers]
	}
	return out, "", nil
}

// containerLabelMatcher builds the predicate collectContainers applies to each
// container's labels from the host's configured filter, the
// docker.container_label_filter key of plan 0.4.2.
//
// The filter string is parsed by internal/config — Docker.Allowlist is the one
// reader of the "k=v,k2=v2" syntax — so the inventory cannot disagree with the
// policy internal/docker enforces. A configuration that cannot produce an
// allowlist matches nothing rather than everything: a filter this package
// cannot read must never widen what a host reports (plan 0.4.3).
func (c *Collector) containerLabelMatcher() func(map[string]string) bool {
	var pairs map[string]string
	if c != nil && c.cfg != nil {
		allow, err := c.cfg.Docker.Allowlist()
		if err != nil {
			return func(map[string]string) bool { return false }
		}
		pairs = allow.ContainerLabels
	}
	return labelFilterMatcher(pairs)
}

// labelFilterMatcher turns a required label set into the predicate
// collectContainers applies. An empty or nil set matches every container, which
// is the documented default meaning the whole host daemon (plan 0.4.2);
// otherwise every pair must be present on the container with exactly that
// value, whatever else it carries. The set is copied, so a caller's map cannot
// change what the predicate matches after this returns.
func labelFilterMatcher(pairs map[string]string) func(map[string]string) bool {
	want := maps.Clone(pairs)
	if len(want) == 0 {
		return func(map[string]string) bool { return true }
	}
	return func(labels map[string]string) bool {
		if len(labels) == 0 {
			return false
		}
		for key, value := range want {
			got, ok := labels[key]
			if !ok || got != value {
				return false
			}
		}
		return true
	}
}
