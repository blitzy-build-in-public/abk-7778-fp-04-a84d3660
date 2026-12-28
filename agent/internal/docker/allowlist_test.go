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

	if len(allowlistRefusedVerbs) < 25 {
		t.Fatalf("refused verb table has %d entries, want at least 25: the boundary is only as tight as the inputs it refuses",
			len(allowlistRefusedVerbs))
	}
	for _, verb := range allowlistRefusedVerbs {
		if AllowedVerb(verb) {
			t.Errorf("AllowedVerb(%q) = true, want the verb refused", verb)
		}
	}
}

// allowlistRefusedVerbs is every input the verb boundary must refuse: the
// operations plan 0.4.3 keeps out of the binary, the Docker Engine daemon calls
// this package deliberately does not compile, the near-misses of an allowed name
// a loosely matched allowlist would let through, and the empty and meaningless
// strings a malformed frame could carry.
//
// It is a package-level slice rather than a literal inside one test so the
// closure test can compare AllowedVerb against Verbs() over the same universe
// of inputs. Nothing writes to it after initialisation.
var allowlistRefusedVerbs = []string{
	// The daemon calls plan 0.4.3 excludes from the compiled surface. There is
	// no code path to any of them, so the boundary has to refuse the names too.
	"exec", "attach", "create", "archive", "export", "copy", "update", "remove",
	// The Docker Engine calls as the API spells them, none of which this
	// package compiles.
	"ContainerExec", "ContainerExecStart", "ContainerAttach", "ContainerCreate",
	"ContainerRemove", "ContainerRename", "ContainerUpdate", "ContainerExecInspect",
	"ImageRemove", "ImageInspect", "ImageBuild", "ImagePush", "NetworkList", "VolumeRm",
	// Near-misses of an allowed name: another case, another separator,
	// surrounding whitespace, a truncated or extended name, a command appended.
	"containerlist", "CONTAINERLIST", "containerrestart", "ContainerList ",
	" ContainerList", " containerlist", "ContainerList\n", "container.list",
	"ContainerList;exec", "ImagePull:", "ContainerList2", "Container",
	// Nothing at all, whitespace alone, and a word that names nothing.
	"", " ", "unknown",
}

// TestAllowedVerbNearMissesFailClosed pins the property the whole boundary
// rests on: matching is exact, case-sensitive and whole-string. No prefix,
// suffix or case-insensitive form of an allowed verb is accepted, which is what
// makes "an unknown verb is an error in the caller, never a fallthrough" true
// (plan 0.4.3).
func TestAllowedVerbNearMissesFailClosed(t *testing.T) {
	t.Parallel()

	for _, verb := range Verbs() {
		name := string(verb)
		nearMisses := []struct {
			label string
			value string
		}{
			{"lower case", strings.ToLower(name)},
			{"upper case", strings.ToUpper(name)},
			{"truncated", name[:len(name)-1]},
			{"extended", name + "X"},
			{"leading space", " " + name},
			{"trailing space", name + " "},
			{"inner separator", name[:len(name)/2] + "." + name[len(name)/2:]},
			{"call syntax appended", name + "(ctx)"},
		}
		for _, near := range nearMisses {
			if near.value == name {
				// A verb already written the way this form would write it would
				// turn the near-miss check into a restatement of the allowed case.
				continue
			}
			t.Run(name+"/"+near.label, func(t *testing.T) {
				t.Parallel()

				if AllowedVerb(near.value) {
					t.Errorf("AllowedVerb(%q) = true, want a near-miss of %q refused", near.value, name)
				}
			})
		}
	}
}

// TestAllowedVerbAndVerbsAgreeInBothDirections proves the two public views of
// the boundary cannot drift apart: every verb Verbs() lists is allowed, and no
// string AllowedVerb accepts is missing from Verbs(). Both directions are
// checked over the union of the listed verbs and every refused input, so a verb
// added to one side alone fails here rather than becoming a silent widening of
// the privilege surface.
func TestAllowedVerbAndVerbsAgreeInBothDirections(t *testing.T) {
	t.Parallel()

	listed := Verbs()
	if len(listed) != 7 {
		t.Fatalf("Verbs() = %v, want the closed set of 7", listed)
	}
	set := make(map[Verb]struct{}, len(listed))
	for _, verb := range listed {
		if _, duplicate := set[verb]; duplicate {
			t.Errorf("Verbs() lists %q twice, want each verb once", verb)
		}
		set[verb] = struct{}{}
	}

	universe := make([]string, 0, len(listed)+len(allowlistRefusedVerbs))
	for _, verb := range listed {
		universe = append(universe, string(verb))
	}
	universe = append(universe, allowlistRefusedVerbs...)

	for _, candidate := range universe {
		_, inList := set[Verb(candidate)]
		if allowed := AllowedVerb(candidate); allowed != inList {
			t.Errorf("AllowedVerb(%q) = %v while Verbs() membership = %v, want the two to agree",
				candidate, allowed, inList)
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
	// The index is the part an operator can act on: it names the entry of
	// docker.image_allowlist to fix. The pattern text is left out with the
	// reference, so the message names a position and never the content.
	if strings.Contains(err.Error(), "nginx") || strings.Contains(err.Error(), "^") {
		t.Errorf("error %q carries pattern text, want only the entry index", err)
	}
}

// TestNewAllowlistCopiesRegistries proves the policy holds its own copy of the
// registry list: configuration is immutable once validated (plan 0.14.1), so a
// caller writing to its slice afterwards must neither widen nor narrow the set
// of registries the policy admits.
func TestNewAllowlistCopiesRegistries(t *testing.T) {
	t.Parallel()

	registries := []string{dockerHubRegistry, "ghcr.io"}
	policy, err := NewAllowlist(config.DockerAllowlist{Registries: registries})
	if err != nil {
		t.Fatalf("NewAllowlist: %v", err)
	}

	// Both entries are overwritten in place after the policy was built; a policy
	// that kept the caller's slice would now allow evil.example and refuse
	// Docker Hub.
	registries[0] = "evil.example"
	registries[1] = "evil.example"

	if err := policy.ValidateImage("nginx"); err != nil {
		t.Errorf("ValidateImage(nginx) = %v, want nil: the policy must keep the registries it was built with", err)
	}
	if err := policy.ValidateImage("ghcr.io/acme/app:1"); err != nil {
		t.Errorf("ValidateImage(ghcr.io/acme/app:1) = %v, want nil: the policy must keep the registries it was built with", err)
	}
	allowlistAssertRefusal(t, policy.ValidateImage("evil.example/acme/app:1"),
		ErrRegistryNotAllowed, "docker.registry_allowlist")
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
		"nginx:1.27",
		"nginx:Latest-1.2",
		"library/nginx",
		"library/nginx:latest",
		"team/app:v1",
		"docker.io/library/nginx",
		"docker.io/library/nginx:1.27",
		"docker.io/acme/team/app:1.2.3-rc.1",
		"index.docker.io/library/nginx",
		"registry-1.docker.io/team/app",
		"ghcr.io/acme/app:v1",
		"ghcr.io/acme/app@" + digest,
		"localhost/app",
		"nginx@" + digest,
		"nginx:1.27@" + digest,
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
			name:     "whitespace only without a control character",
			ref:      "   ",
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
			name:     "shell metacharacter with a space",
			ref:      "nginx; rm -rf /",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "backgrounded command",
			ref:      "nginx && curl x",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "piped command",
			ref:      "nginx|sh",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "command substitution",
			ref:      "$(id)",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "backtick substitution",
			ref:      "`id`",
			wantErr:  ErrInvalidReference,
			wantText: "shell metacharacter",
		},
		{
			name:     "quote and newline",
			ref:      "nginx\"\n",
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
			name:     "upper case repository behind a registry host",
			ref:      "docker.io/library/Nginx:1.27",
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
			name:     "digest one hex digit short",
			ref:      "nginx@sha256:" + strings.Repeat("a", 63),
			wantErr:  ErrInvalidReference,
			wantText: "digest not 64 lower-case hex",
		},
		{
			name:     "digest one hex digit long",
			ref:      "nginx@sha256:" + strings.Repeat("a", 65),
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
			name:     "digest with the wrong algorithm",
			ref:      "nginx@md5:" + strings.Repeat("a", 64),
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
			name:     "path traversal behind a registry host",
			ref:      "docker.io/library/../../etc/passwd",
			wantErr:  ErrInvalidReference,
			wantText: "path traversal",
		},
		{
			name: "leading parent directory is refused by the pattern",
			// The pattern requires an alphanumeric first byte, so a reference
			// that starts with a parent segment never reaches the segment check
			// and is reported as an illegal character instead.
			ref:      "../app",
			wantErr:  ErrInvalidReference,
			wantText: "illegal character",
		},
		{
			name:     "trailing parent directory",
			ref:      "app/..",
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
			name:     "double separator behind a registry host",
			ref:      "docker.io//library/nginx",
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
			name:     "trailing separator behind a registry host",
			ref:      "docker.io/library/nginx/",
			wantErr:  ErrInvalidReference,
			wantText: "empty path segment",
		},
		{
			name:     "leading separator",
			ref:      "/nginx",
			wantErr:  ErrInvalidReference,
			wantText: "illegal character",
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
			name:     "allowed docker hub carrying a port is refused by the pattern",
			ref:      "docker.io:5000/team/app",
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

// TestValidateImageRefusesPortBearingRegistries pins what the reference pattern
// does to a registry that carries a port, on both a host name that is on the
// registry allowlist and one that is not.
//
// imageReferencePattern admits ':' only as the tag separator, so
// "localhost:5000/app" and "docker.io:5000/team/app" fail the pattern before any
// registry allowlist is consulted: the reason is the generic illegal character
// rather than the registry check, because the pattern never let the reference
// reach it. That is why agent/internal/config rejects a port-bearing
// docker.registry_allowlist entry at startup — no reference this pattern admits
// could ever name such a registry, so an entry carrying a port would be
// silently dead configuration.
func TestValidateImageRefusesPortBearingRegistries(t *testing.T) {
	t.Parallel()

	// Docker Hub is on this policy by its default name and localhost is listed
	// explicitly, so a reference the registry check accepted would be admitted:
	// the refusal below can only come from the pattern.
	policy := allowlistPolicy(t, []string{dockerHubRegistry, "localhost"})

	for _, ref := range []string{
		"localhost:5000/app",
		"docker.io:5000/team/app",
		"registry:5000/team/app",
	} {
		err := policy.ValidateImage(ref)
		allowlistAssertRefusal(t, err, ErrInvalidReference, "illegal character")
		if strings.Contains(err.Error(), ref) {
			t.Errorf("error %q echoes the refused reference %q; a rejected payload must not travel into a message", err, ref)
		}
	}
}

// TestValidateImageTreatsDockerHubAliasesInterchangeably pins the alias rule
// from the allowlist side: docker.io, index.docker.io and registry-1.docker.io
// are three names for one registry, so an entry naming any of them admits a
// reference spelling any of the others, and admits an unqualified Docker Hub
// reference too.
func TestValidateImageTreatsDockerHubAliasesInterchangeably(t *testing.T) {
	t.Parallel()

	references := []string{
		"nginx",
		"library/nginx:1.27",
		"docker.io/library/nginx",
		"index.docker.io/team/app",
		"registry-1.docker.io/team/app",
	}
	for _, allowed := range []string{"docker.io", "index.docker.io", "registry-1.docker.io"} {
		policy := allowlistPolicy(t, []string{allowed})
		for _, ref := range references {
			t.Run(allowed+"|"+ref, func(t *testing.T) {
				t.Parallel()

				if err := policy.ValidateImage(ref); err != nil {
					t.Errorf("registry allowlist %q: ValidateImage(%q) = %v, want nil: every Docker Hub host name means the same registry",
						allowed, ref, err)
				}
			})
		}
	}
}

// TestValidateImageRefusesRegistriesOffTheAllowlist holds the registry check to
// both sides of the boundary: against a policy that allows Docker Hub alone,
// quay.io and ghcr.io are refused whatever the reference's shape, and the same
// ghcr.io reference is admitted once ghcr.io joins the allowlist.
func TestValidateImageRefusesRegistriesOffTheAllowlist(t *testing.T) {
	t.Parallel()

	digest := "sha256:" + strings.Repeat("a", 64)
	dockerHubOnly := allowlistPolicy(t, []string{dockerHubRegistry})

	for _, ref := range []string{
		"quay.io/acme/app:1",
		"ghcr.io/acme/app:1",
		"ghcr.io/acme/app@" + digest,
	} {
		err := dockerHubOnly.ValidateImage(ref)
		allowlistAssertRefusal(t, err, ErrRegistryNotAllowed, "docker.registry_allowlist")
		if strings.Contains(err.Error(), ref) {
			t.Errorf("error %q echoes the refused reference %q; a rejected payload must not travel into a message", err, ref)
		}
	}

	widened := allowlistPolicy(t, []string{dockerHubRegistry, "ghcr.io"})
	for _, ref := range []string{
		"ghcr.io/acme/app:1",
		"ghcr.io/acme/app@" + digest,
	} {
		if err := widened.ValidateImage(ref); err != nil {
			t.Errorf("ValidateImage(%q) = %v, want nil once ghcr.io is allowlisted", ref, err)
		}
	}
}

// TestValidateImageMatchesTheImageAllowlistWholeReference is the guard against a
// silently widened pull policy. An image allowlist entry admits a reference only
// when it matches that reference whole, from its first byte to its last: with
// ^nginx$ the fully qualified "docker.io/library/nginx" is refused, while
// ^docker\.io/library/nginx(:.*)?$ admits it. An entry that matches only a part
// of the reference — the same expression without its anchors — admits nothing
// at all, so the boundary is the whole-string rule itself and not an operator
// remembering to anchor a pattern. The same check is run on a policy that allows
// two registries and one image allowlist, where the image allowlist is the only
// thing standing between the daemon and a pull.
func TestValidateImageMatchesTheImageAllowlistWholeReference(t *testing.T) {
	t.Parallel()

	narrow := allowlistPolicy(t, []string{dockerHubRegistry}, `^nginx$`)
	if err := narrow.ValidateImage("nginx"); err != nil {
		t.Errorf("ValidateImage(nginx) = %v, want nil: the entry matches it whole", err)
	}
	for _, ref := range []string{"docker.io/library/nginx", "docker.io/library/nginx:1.27"} {
		err := narrow.ValidateImage(ref)
		allowlistAssertRefusal(t, err, ErrImageNotAllowed, "whole reference")
		if strings.Contains(err.Error(), ref) {
			t.Errorf("error %q echoes the refused reference %q; a rejected payload must not travel into a message", err, ref)
		}
	}

	exact := allowlistPolicy(t, []string{dockerHubRegistry}, `^docker\.io/library/nginx(:.*)?$`)
	for _, ref := range []string{"docker.io/library/nginx", "docker.io/library/nginx:1.27"} {
		if err := exact.ValidateImage(ref); err != nil {
			t.Errorf("ValidateImage(%q) = %v, want nil: the entry matches it whole", ref, err)
		}
	}

	// Two registries and one image allowlist: the registry check passes for both
	// hosts, so the image allowlist is the only thing deciding, and it admits
	// the ghcr.io image while refusing a Docker Hub one the registry check let
	// through.
	twoRegistries := allowlistPolicy(t, []string{dockerHubRegistry, "ghcr.io"}, `^ghcr\.io/acme/app(:.*)?$`)
	if err := twoRegistries.ValidateImage("ghcr.io/acme/app:1"); err != nil {
		t.Errorf("ValidateImage(ghcr.io/acme/app:1) = %v, want nil: the entry matches it whole", err)
	}
	err := twoRegistries.ValidateImage("docker.io/library/nginx:1.27")
	allowlistAssertRefusal(t, err, ErrImageNotAllowed, "whole reference")
	if strings.Contains(err.Error(), "docker.io/library/nginx:1.27") {
		t.Errorf("error %q echoes the refused reference; a rejected payload must not travel into a message", err)
	}

	unanchored := allowlistPolicy(t, []string{dockerHubRegistry}, `docker\.io/library/nginx`)
	err = unanchored.ValidateImage("docker.io/library/nginx:1.27")
	allowlistAssertRefusal(t, err, ErrImageNotAllowed, "whole reference")
	if strings.Contains(err.Error(), "docker.io/library/nginx:1.27") {
		t.Errorf("error %q echoes the refused reference; a rejected payload must not travel into a message", err)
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

	// An empty registry list fails closed. NewAllowlist never produces one — a
	// config with no usable registry falls back to Docker Hub, so no reference
	// is ever lost to a constructor default — which leaves the zero Allowlist as
	// the one policy holding an empty registry set, and it refuses every
	// reference rather than reading as "no restriction".
	zero := &Allowlist{}
	for _, ref := range []string{"nginx", "docker.io/library/nginx", "ghcr.io/acme/app:1", "nginx:1.27"} {
		allowlistAssertRefusal(t, zero.ValidateImage(ref), ErrRegistryNotAllowed, "docker.registry_allowlist")
	}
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

	// The filter is a subset test, never an equality test: the labels the
	// daemon attaches on its own account — the compose project, an image label,
	// a simulation label — have to be able to coexist with the pairs the filter
	// names. Equality would reject a container for carrying more labels than
	// the administrator listed.
	cases := []struct {
		name   string
		policy *Allowlist
		labels map[string]string
		want   bool
	}{
		{"nil policy refuses nil labels", nilPolicy, nil, false},
		{"nil policy refuses matching labels", nilPolicy, map[string]string{"fleetview.host": "sim-a"}, false},
		{"empty filter matches nil labels", empty, nil, true},
		{"empty filter matches an empty label map", empty, map[string]string{}, true},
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
		{"two pairs match beside unrelated labels", two, map[string]string{
			"fleetview.host":                 "sim-a",
			"fleetview.role":                 "web",
			"com.docker.compose.name":        "app",
			"org.opencontainers.image.title": "nginx",
		}, true},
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

	policy := allowlistWithLabels(t, map[string]string{
		"fleetview.role": "web",
		"fleetview.host": "sim-a",
		"fleetview.tier": "frontend",
	})
	want := []string{"fleetview.host=sim-a", "fleetview.role=web", "fleetview.tier=frontend"}
	// LabelFilters sorts what it returns, so its order does not follow Go's
	// randomised map iteration: every call over the same three-pair filter must
	// return the identical slice, which is what lets a test — or a query log —
	// compare two calls for equality.
	for call := 1; call <= 10; call++ {
		if got := policy.LabelFilters(); !slices.Equal(got, want) {
			t.Fatalf("call %d: LabelFilters() = %v, want %v", call, got, want)
		}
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
