package docker

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// allowlistPolicy builds a policy from the registries and patterns a test
// needs, failing the test rather than returning an error so each test states
// only the policy it is pinning.
func allowlistPolicy(t *testing.T, registries []string, patterns ...string) *Allowlist {
	t.Helper()
	images := make([]*regexp.Regexp, 0, len(patterns))
	for _, pattern := range patterns {
		images = append(images, regexp.MustCompile(pattern))
	}
	policy, err := NewAllowlist(config.DockerAllowlist{
		SocketPath: "/var/run/docker.sock",
		Registries: registries,
		Images:     images,
	})
	if err != nil {
		t.Fatalf("NewAllowlist(%v, %v): %v", registries, patterns, err)
	}
	return policy
}

// allowlistWithLabels builds a policy whose only feature is a container label
// filter over the default Docker Hub registry.
func allowlistWithLabels(t *testing.T, labels map[string]string) *Allowlist {
	t.Helper()
	policy, err := NewAllowlist(config.DockerAllowlist{
		Registries:      []string{dockerHubRegistry},
		ContainerLabels: labels,
	})
	if err != nil {
		t.Fatalf("NewAllowlist(labels=%v): %v", labels, err)
	}
	return policy
}

// allowlistAssertRefusal asserts that err wraps want and names wantText, which
// is how every ValidateImage refusal is classified without parsing the whole
// sentence.
func allowlistAssertRefusal(t *testing.T, err, want error, wantText string) {
	t.Helper()
	if err == nil {
		t.Fatalf("ValidateImage = nil, want a refusal wrapping %v", want)
	}
	if !errors.Is(err, want) {
		t.Fatalf("ValidateImage error = %v, want it to wrap %v", err, want)
	}
	if !strings.Contains(err.Error(), wantText) {
		t.Fatalf("ValidateImage error = %q, want it to name %q", err, wantText)
	}
}

// TestVerbsListsTheClosedVerbSet pins the privilege surface to the seven daemon
// calls the plan enumerates, in the fixed sorted order, and proves the returned
// slice is a copy the caller cannot use to widen the set.
func TestVerbsListsTheClosedVerbSet(t *testing.T) {
	t.Parallel()

	want := []Verb{
		VerbContainerInspect,
		VerbContainerList,
		VerbContainerLogs,
		VerbContainerRestart,
		VerbContainerStart,
		VerbContainerStop,
		VerbImagePull,
	}
	got := Verbs()
	if !slices.Equal(got, want) {
		t.Fatalf("Verbs() = %v, want %v", got, want)
	}
	if !slices.IsSorted(got) {
		t.Errorf("Verbs() = %v, want sorted order", got)
	}
	if len(got) != 7 {
		t.Errorf("Verbs() returned %d verbs, want the closed set of 7", len(got))
	}
	for _, verb := range got {
		if !AllowedVerb(string(verb)) {
			t.Errorf("AllowedVerb(%q) = false, want every listed verb allowed", verb)
		}
	}

	got[0] = Verb("ContainerExec")
	again := Verbs()
	if again[0] != VerbContainerInspect {
		t.Fatalf("Verbs()[0] = %q after mutating a previous result, want %q", again[0], VerbContainerInspect)
	}
}

// TestAllowedVerbRefusesAnythingButTheSeven holds the verb boundary to exact
// matching: the daemon calls this package does not compile — exec, attach and
// the rest — are refused however they are spelled, and so is every near-miss of
// an allowed name.
func TestAllowedVerbRefusesAnythingButTheSeven(t *testing.T) {
	t.Parallel()

	for _, verb := range []string{
		"ContainerList",
		"ContainerInspect",
		"ContainerLogs",
		"ContainerStart",
		"ContainerStop",
		"ContainerRestart",
		"ImagePull",
	} {
		if !AllowedVerb(verb) {
			t.Errorf("AllowedVerb(%q) = false, want true", verb)
		}
	}

	for _, verb := range []string{
		"", " ", "exec", "attach", "create", "cp", "archive", "export", "update",
		"remove", "ContainerRemove", "ContainerExec", "ImagePush", "ImageRemove",
		"containerlist", "CONTAINERLIST", "ContainerList ", " ContainerList",
		"ContainerList\n", "container.list", "ContainerList;exec", "ImagePull:",
	} {
		if AllowedVerb(verb) {
			t.Errorf("AllowedVerb(%q) = true, want the verb refused", verb)
		}
	}
}

// TestNewAllowlistCanonicalisesRegistries proves registry entries are folded to
// one canonical form as the policy is built: lower case, trailing separator
// stripped, Docker Hub aliases merged, empty entries dropped.
func TestNewAllowlistCanonicalisesRegistries(t *testing.T) {
	t.Parallel()

	policy, err := NewAllowlist(config.DockerAllowlist{
		Registries: []string{
			"Docker.IO/", " index.docker.io ", "registry-1.docker.io",
			"GHCR.IO/", "", "   ", "quay.io",
		},
	})
	if err != nil {
		t.Fatalf("NewAllowlist: %v", err)
	}

	want := map[string]struct{}{
		dockerHubRegistry: {},
		"ghcr.io":         {},
		"quay.io":         {},
	}
	if len(policy.registries) != len(want) {
		t.Fatalf("registries = %v, want exactly %v", policy.registries, want)
	}
	for registry := range want {
		if _, ok := policy.registries[registry]; !ok {
			t.Errorf("registries = %v, want %q among them", policy.registries, registry)
		}
	}
}

// TestNewAllowlistFallsBackToDockerHubWhenNoRegistrySurvives covers the
// defence-in-depth default: a hand-built config.DockerAllowlist whose entries
// are all empty still yields a policy that admits Docker Hub rather than one
// that admits nothing, and a nil registry list does the same.
func TestNewAllowlistFallsBackToDockerHubWhenNoRegistrySurvives(t *testing.T) {
	t.Parallel()

	cases := map[string][]string{
		"nil list":      nil,
		"empty list":    {},
		"blank entries": {"", "   ", "/"},
	}
	for name, registries := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			policy, err := NewAllowlist(config.DockerAllowlist{Registries: registries})
			if err != nil {
				t.Fatalf("NewAllowlist(%v): %v", registries, err)
			}
			if len(policy.registries) != 1 {
				t.Fatalf("registries = %v, want only %q", policy.registries, dockerHubRegistry)
			}
			if _, ok := policy.registries[dockerHubRegistry]; !ok {
				t.Fatalf("registries = %v, want %q", policy.registries, dockerHubRegistry)
			}
			if err := policy.ValidateImage("nginx"); err != nil {
				t.Errorf("ValidateImage(nginx) = %v, want the Docker Hub default to admit it", err)
			}
		})
	}
}

// TestNewAllowlistRejectsNilImageExpression proves an uncompiled entry is
// refused as a configuration fault rather than silently admitted: the error
// names the entry's index and carries no pattern text.
func TestNewAllowlistRejectsNilImageExpression(t *testing.T) {
	t.Parallel()

	policy, err := NewAllowlist(config.DockerAllowlist{
		Registries: []string{dockerHubRegistry},
		Images:     []*regexp.Regexp{regexp.MustCompile(`^nginx$`), nil},
	})
	if policy != nil {
		t.Errorf("NewAllowlist returned policy %+v beside the error, want nil", policy)
	}
	allowlistAssertRefusal(t, err, ErrInvalidReference, "entry 1")
}

// TestNewAllowlistCopiesContainerLabels proves the policy holds its own copy of
// the label filter: configuration is immutable once validated, so a caller
// writing to its map afterwards must not widen or narrow the filter the policy
// applies.
func TestNewAllowlistCopiesContainerLabels(t *testing.T) {
	t.Parallel()

	labels := map[string]string{"fleetview.host": "sim-a"}
	policy, err := NewAllowlist(config.DockerAllowlist{
		Registries:      []string{dockerHubRegistry},
		ContainerLabels: labels,
	})
	if err != nil {
		t.Fatalf("NewAllowlist: %v", err)
	}

	labels["fleetview.host"] = "sim-b"
	labels["fleetview.extra"] = "widened"

	if !policy.Match(map[string]string{"fleetview.host": "sim-a"}) {
		t.Error("Match(sim-a) = false, want true: the policy must keep the labels it was built with")
	}
	if policy.Match(map[string]string{"fleetview.host": "sim-b"}) {
		t.Error("Match(sim-b) = true, want false: a later write to the caller's map must not reach the policy")
	}
	if got := policy.LabelFilters(); !slices.Equal(got, []string{"fleetview.host=sim-a"}) {
		t.Errorf("LabelFilters() = %v, want [fleetview.host=sim-a]", got)
	}
}

// TestValidateImageAcceptsAllowedReferences covers the references a correctly
// configured host must be able to pull: a bare Docker Hub name, a tagged one,
// the fully qualified forms, an alias-spelled Hub reference, another allowed
// registry, a digest, a tag with a digest, and a localhost registry.
func TestValidateImageAcceptsAllowedReferences(t *testing.T) {
	t.Parallel()

	policy := allowlistPolicy(t, []string{dockerHubRegistry, "ghcr.io", "localhost"})
	digest := "sha256:" + strings.Repeat("a", 64)

	for _, ref := range []string{
		"nginx",
		"nginx:1.25",
		"nginx:Latest-1.2",
		"library/nginx",
		"team/app:v1",
		"docker.io/library/nginx",
		"docker.io/library/nginx:1.25",
		"index.docker.io/library/nginx",
		"registry-1.docker.io/team/app",
		"ghcr.io/team/app:v1",
		"localhost/app",
		"nginx@" + digest,
		"nginx:1.25@" + digest,
	} {
		if err := policy.ValidateImage(ref); err != nil {
			t.Errorf("ValidateImage(%q) = %v, want nil", ref, err)
		}
	}
}

// TestValidateImageRefusesInFixedOrder walks every refusal the policy can give,
// in the order allowlist.go states them: blank, pattern, traversal, empty
// segment, registry, repository, image allowlist. Each refusal carries the
// sentinel that classifies it.
func TestValidateImageRefusesInFixedOrder(t *testing.T) {
	t.Parallel()

	policy := allowlistPolicy(t, []string{dockerHubRegistry, "ghcr.io", "localhost"})
	cases := []struct {
		name     string
		ref      string
		wantErr  error
		wantText string
	}{
		{
			name:     "empty reference",
			ref:      "",
			wantErr:  ErrEmptyReference,
			wantText: "blank",
		},
		{
			name:     "whitespace only",
			ref:      " \t\n",
			wantErr:  ErrEmptyReference,
			wantText: "blank",
		},
		{
			name:     "shell metacharacter",
			ref:      "nginx;rm -rf /",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "whitespace inside",
			ref:      "nginx latest",
			wantErr:  ErrInvalidReference,
			wantText: "whitespace or control character",
		},
		{
			name:     "illegal character",
			ref:      "nginx+1",
			wantErr:  ErrInvalidReference,
			wantText: "illegal character",
		},
		{
			name:     "upper case repository",
			ref:      "Nginx",
			wantErr:  ErrInvalidReference,
			wantText: "uppercase character",
		},
		{
			name:     "short digest",
			ref:      "nginx@sha256:abcd",
			wantErr:  ErrInvalidReference,
			wantText: "digest not 64 lower-case hex",
		},
		{
			name:     "upper case digest",
			ref:      "nginx@sha256:" + strings.Repeat("A", 64),
			wantErr:  ErrInvalidReference,
			wantText: "digest not 64 lower-case hex",
		},
		{
			name:     "path traversal",
			ref:      "nginx/../../etc/passwd",
			wantErr:  ErrInvalidReference,
			wantText: "path traversal",
		},
		{
			name:     "traversal is reported ahead of an empty segment",
			ref:      "nginx/../",
			wantErr:  ErrInvalidReference,
			wantText: "path traversal",
		},
		{
			name:     "double separator",
			ref:      "nginx//app",
			wantErr:  ErrInvalidReference,
			wantText: "empty path segment",
		},
		{
			name:     "trailing separator",
			ref:      "nginx/",
			wantErr:  ErrInvalidReference,
			wantText: "empty path segment",
		},
		{
			name:     "registry carrying a port is refused by the pattern",
			ref:      "registry:5000/team/app",
			wantErr:  ErrInvalidReference,
			wantText: "illegal character",
		},
		{
			name:     "allowed localhost registry carrying a port is refused by the pattern",
			ref:      "localhost:5000/app",
			wantErr:  ErrInvalidReference,
			wantText: "illegal character",
		},
		{
			name:     "registry not on the allowlist",
			ref:      "quay.io/team/app",
			wantErr:  ErrRegistryNotAllowed,
			wantText: "registry host is not on docker.registry_allowlist",
		},
		{
			name:     "docker hub host with no repository",
			ref:      "docker.io",
			wantErr:  ErrInvalidReference,
			wantText: "registry host without a repository",
		},
		{
			name:     "alias host with no repository",
			ref:      "index.docker.io",
			wantErr:  ErrInvalidReference,
			wantText: "registry host without a repository",
		},
		{
			name:     "allowed registry host with no repository",
			ref:      "ghcr.io",
			wantErr:  ErrInvalidReference,
			wantText: "registry host without a repository",
		},
		{
			name:     "localhost with no repository",
			ref:      "localhost",
			wantErr:  ErrInvalidReference,
			wantText: "registry host without a repository",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := policy.ValidateImage(tc.ref)
			allowlistAssertRefusal(t, err, tc.wantErr, tc.wantText)
			if strings.Contains(err.Error(), tc.ref) && tc.ref != "" {
				t.Errorf("error %q echoes the refused reference %q; a rejected payload must not travel into a message",
					err, tc.ref)
			}
		})
	}
}

// TestValidateImageRefusesWhenNoRegistryIsAllowed covers the registry check from
// the other side: a policy that allows only another registry refuses a bare
// Docker Hub name, which the pattern and the path checks would otherwise admit.
func TestValidateImageRefusesWhenNoRegistryIsAllowed(t *testing.T) {
	t.Parallel()

	policy := allowlistPolicy(t, []string{"ghcr.io"})
	for _, ref := range []string{"nginx", "docker.io/library/nginx", "index.docker.io/library/nginx"} {
		err := policy.ValidateImage(ref)
		allowlistAssertRefusal(t, err, ErrRegistryNotAllowed, "docker.registry_allowlist")
	}
}

// TestValidateImageMatchesTheImageAllowlistWhole proves an image allowlist entry
// is a whole-string match: an entry naming a prefix or a fragment of the
// reference refuses it, because an unanchored pattern must never widen the
// policy to anything containing it.
func TestValidateImageMatchesTheImageAllowlistWhole(t *testing.T) {
	t.Parallel()

	policy := allowlistPolicy(t, []string{"ghcr.io"},
		`ghcr\.io/team/app`,
		`team`,
		`ghcr\.io/team/(app|worker)`,
	)

	if err := policy.ValidateImage("ghcr.io/team/app"); err != nil {
		t.Errorf("ValidateImage(ghcr.io/team/app) = %v, want nil: an entry matches it whole", err)
	}
	if err := policy.ValidateImage("ghcr.io/team/worker"); err != nil {
		t.Errorf("ValidateImage(ghcr.io/team/worker) = %v, want nil: an entry matches it whole", err)
	}
	for _, ref := range []string{
		"ghcr.io/team/app:v1",
		"ghcr.io/team/app2",
		"ghcr.io/team/other",
	} {
		err := policy.ValidateImage(ref)
		allowlistAssertRefusal(t, err, ErrImageNotAllowed, "whole reference")
	}
}

// TestValidateImageNilReceiverAndZeroPolicyRefuseEverything pins the
// fail-closed default in both directions: a nil policy has no allowlist at all,
// and a zero Allowlist has an empty registry list, so neither admits anything.
func TestValidateImageNilReceiverAndZeroPolicyRefuseEverything(t *testing.T) {
	t.Parallel()

	var nilPolicy *Allowlist
	allowlistAssertRefusal(t, nilPolicy.ValidateImage("nginx"), ErrRegistryNotAllowed, "no allowlist configured")

	zero := &Allowlist{}
	allowlistAssertRefusal(t, zero.ValidateImage("nginx"), ErrRegistryNotAllowed, "docker.registry_allowlist")
}

// TestMatchAppliesEveryLabelPair covers the container label filter: an empty
// filter is the whole daemon, a non-empty one requires every pair to be present
// with exactly that value, a nil *Allowlist refuses everything, and a nil label
// map on the container fails a non-empty filter.
func TestMatchAppliesEveryLabelPair(t *testing.T) {
	t.Parallel()

	empty := allowlistPolicy(t, nil)
	one := allowlistWithLabels(t, map[string]string{"fleetview.host": "sim-a"})
	two := allowlistWithLabels(t, map[string]string{"fleetview.host": "sim-a", "fleetview.role": "web"})

	var nilPolicy *Allowlist

	cases := []struct {
		name   string
		policy *Allowlist
		labels map[string]string
		want   bool
	}{
		{"nil policy refuses nil labels", nilPolicy, nil, false},
		{"nil policy refuses matching labels", nilPolicy, map[string]string{"fleetview.host": "sim-a"}, false},
		{"empty filter matches nil labels", empty, nil, true},
		{"empty filter matches any labels", empty, map[string]string{"anything": "at-all"}, true},
		{"filter refuses nil labels", one, nil, false},
		{"filter refuses an empty label map", one, map[string]string{}, false},
		{"filter refuses a missing key", one, map[string]string{"other": "sim-a"}, false},
		{"filter refuses a different value", one, map[string]string{"fleetview.host": "sim-b"}, false},
		{"filter matches the exact pair", one, map[string]string{"fleetview.host": "sim-a"}, true},
		{"filter ignores labels it does not name", one, map[string]string{"fleetview.host": "sim-a", "extra": "x"}, true},
		{"two pairs refuse a partial match", two, map[string]string{"fleetview.host": "sim-a"}, false},
		{"two pairs refuse a wrong second value", two, map[string]string{"fleetview.host": "sim-a", "fleetview.role": "db"}, false},
		{"two pairs match both", two, map[string]string{"fleetview.host": "sim-a", "fleetview.role": "web"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := tc.policy.Match(tc.labels); got != tc.want {
				t.Errorf("Match(%v) = %v, want %v", tc.labels, got, tc.want)
			}
		})
	}
}

// TestLabelFiltersReturnsSortedPairs pins the daemon-side filter form: sorted
// "key=value" pairs, and an empty non-nil slice for a nil policy or an empty
// filter so nothing is added to a query.
func TestLabelFiltersReturnsSortedPairs(t *testing.T) {
	t.Parallel()

	var nilPolicy *Allowlist
	if got := nilPolicy.LabelFilters(); got == nil || len(got) != 0 {
		t.Errorf("nil policy LabelFilters() = %v, want an empty non-nil slice", got)
	}

	empty := allowlistPolicy(t, nil)
	if got := empty.LabelFilters(); got == nil || len(got) != 0 {
		t.Errorf("empty filter LabelFilters() = %v, want an empty non-nil slice", got)
	}

	policy := allowlistWithLabels(t, map[string]string{"fleetview.role": "web", "fleetview.host": "sim-a"})
	want := []string{"fleetview.host=sim-a", "fleetview.role=web"}
	if got := policy.LabelFilters(); !slices.Equal(got, want) {
		t.Errorf("LabelFilters() = %v, want %v", got, want)
	}
}

// TestResolveReferenceSplitsRegistryAndRepository pins how a reference path is
// split: a first segment carrying a dot or naming localhost is a registry host,
// anything else is Docker Hub, and a Hub repository with no namespace is the
// official "library" one.
func TestResolveReferenceSplitsRegistryAndRepository(t *testing.T) {
	t.Parallel()

	cases := []struct {
		path       string
		registry   string
		repository string
	}{
		{"nginx", dockerHubRegistry, "library/nginx"},
		{"team/app", dockerHubRegistry, "team/app"},
		{"docker.io/nginx", dockerHubRegistry, "library/nginx"},
		{"docker.io/library/nginx", dockerHubRegistry, "library/nginx"},
		{"index.docker.io/team/app", dockerHubRegistry, "team/app"},
		{"registry-1.docker.io/team/app", dockerHubRegistry, "team/app"},
		{"ghcr.io/team/app", "ghcr.io", "team/app"},
		{"localhost/app", "localhost", "app"},
		{"localhost", "localhost", ""},
		{"docker.io", dockerHubRegistry, ""},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()

			registry, repository := resolveReference(tc.path)
			if registry != tc.registry || repository != tc.repository {
				t.Errorf("resolveReference(%q) = (%q, %q), want (%q, %q)",
					tc.path, registry, repository, tc.registry, tc.repository)
			}
		})
	}
}
