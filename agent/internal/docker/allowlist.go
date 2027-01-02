// Package docker is the whole Docker Engine surface the fleetview agent
// compiles into its binary, together with the policy that decides what may be
// reached through it.
//
// The daemon socket is root-equivalent. Docker's own documentation is explicit
// that credentials on /var/run/docker.sock are equivalent to root on the host,
// and that a read-only mount does not reduce that power, because the power is
// in the API rather than in the filesystem permissions. The common mitigation —
// a socket proxy such as docker-socket-proxy — enforces its verb allowlist in
// deployment configuration, where a compose-file edit widens it. This package
// keeps the allowlist in code instead: an allowlist compiled into the binary
// cannot be widened by a compose-file edit, an environment variable or a
// rewritten manifest. That is a deliberate choice, not an oversight: moving it
// into configuration hands host root to whoever can edit a manifest.
//
// The surface is closed at seven daemon calls, enumerated by Verb and
// AllowedVerb: container list, inspect, logs, start, stop, restart, and image
// pull. There is no code path to exec, attach, create, archive, export, copy,
// update or remove, so a compromised control-plane request cannot reach them
// however it is shaped.
//
// Two further policies live here. ValidateImage decides whether an image
// reference may be pulled: it must have the reference pattern's shape, carry no
// path traversal and no empty path segment, name a registry on the host's
// allowlist and, when the host administrator configured one, be matched in full
// by an image allowlist entry. Match and LabelFilters narrow the container
// inventory — and every action taken against it — to containers carrying the
// configured label filter, which is what stands in for a per-host daemon on the
// simulated hosts.
//
// Every exported identifier documents the security property it holds. The
// daemon calls themselves live in client.go.
package docker

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// ---------------------------------------------------------------------------
// The closed verb set
// ---------------------------------------------------------------------------

// Verb names one Docker Engine daemon call this package is willing to make.
//
// A Verb is a name for a compiled call site in client.go, never a value that
// selects behaviour at run time: the daemon surface of this package is the
// fixed set of calls written in client.go, and this type exists so that set can
// be named, listed and tested. The set is closed by construction — a verb that
// is not in allVerbs does not exist in the binary, and AllowedVerb refuses it
// whichever way it was shaped.
//
// Any verb added here must also be added to client.go, to the control channel's
// request types, and to docs/agent.md. Adding one widens the privilege boundary
// of every host the agent runs on, so it is a reviewed change and never a
// configuration change.
type Verb string

// The seven allowed daemon calls, each named for the operation plan 0.4.3
// lists and mapping to exactly one call in client.go.
const (
	// VerbContainerList lists the host's containers, running and stopped.
	// Plan 0.4.3: "List containers".
	VerbContainerList Verb = "ContainerList"
	// VerbContainerInspect reads one container's detail. Plan 0.4.3: the
	// detail behind "List containers" and the state an action returns.
	VerbContainerInspect Verb = "ContainerInspect"
	// VerbContainerLogs reads one container's log stream. Plan 0.4.3:
	// "View container logs".
	VerbContainerLogs Verb = "ContainerLogs"
	// VerbContainerStart starts one container. Plan 0.4.3:
	// "Start / stop / restart container".
	VerbContainerStart Verb = "ContainerStart"
	// VerbContainerStop stops one container. Plan 0.4.3:
	// "Start / stop / restart container".
	VerbContainerStop Verb = "ContainerStop"
	// VerbContainerRestart restarts one container. Plan 0.4.3:
	// "Start / stop / restart container".
	VerbContainerRestart Verb = "ContainerRestart"
	// VerbImagePull pulls an image reference. Plan 0.4.3: "Pull image".
	VerbImagePull Verb = "ImagePull"
)

// allVerbs is the closed verb set in sorted order, and the single source of
// truth behind both Verbs and AllowedVerb, so the two cannot disagree about
// what the binary may call.
//
// It is an array rather than a slice so the set cannot be resized at run time.
var allVerbs = [...]Verb{
	VerbContainerInspect,
	VerbContainerList,
	VerbContainerLogs,
	VerbContainerRestart,
	VerbContainerStart,
	VerbContainerStop,
	VerbImagePull,
}

// allowedVerbs indexes allVerbs by its exact string value. Lookup is an exact
// match on purpose: a map keyed on the verb's own string refuses "" and every
// near-miss for free. Nothing in this package writes to it after
// initialisation.
var allowedVerbs = func() map[Verb]struct{} {
	set := make(map[Verb]struct{}, len(allVerbs))
	for _, verb := range allVerbs {
		set[verb] = struct{}{}
	}
	return set
}()

// AllowedVerb reports whether v names one of the seven daemon calls this
// package compiles.
//
// The comparison is exact. There is no prefix, substring or case-insensitive
// matching anywhere in this function, so "containerlist", "ContainerList " with
// a trailing space, "container" and "" are all refusals rather than
// fallthroughs: a near-miss must fail closed, because a caller that reaches a
// daemon call by way of a loosely matched name is exactly the bug this boundary
// exists to prevent.
func AllowedVerb(v string) bool {
	_, ok := allowedVerbs[Verb(v)]
	return ok
}

// Verbs returns the allowed daemon calls in a fixed, sorted order, so a test
// can assert the set is complete and closed and a reader can see the entire
// privilege surface on one screen.
//
// The result is a fresh slice: mutating it changes nothing in this package.
func Verbs() []Verb {
	verbs := make([]Verb, len(allVerbs))
	copy(verbs, allVerbs[:])
	return verbs
}

// ---------------------------------------------------------------------------
// The image-reference policy
// ---------------------------------------------------------------------------

// imageReferencePattern is the only shape an image reference may have, quoted
// verbatim from plan 0.4.3:
//
//	^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$
//
// It is compiled once at package scope: the reference is checked on every pull
// request, and a regexp compiled per call would be work on a hot path for no
// reason.
//
// What the pattern refuses on its own: an upper-case repository, a shell
// metacharacter (;, &, |, $, a backtick, a quote), whitespace, a newline, and
// any digest that is not exactly 64 lower-case hex.
//
// What it does not refuse, which is why ValidateImage checks further: the dot
// inside the character class admits a "." or ".." path segment, and the same
// class admits an empty or trailing path segment ("nginx//x", "nginx/"). A
// registry carrying a port ("registry:5000/team/app") is refused by the pattern
// itself, because ':' is admitted only as the tag separator — no allowlist
// entry can widen that.
var imageReferencePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$`)

// imageDigestPattern is the digest half of the reference pattern, kept
// separately so a digest that is the wrong shape can be reported as such
// instead of as a generic character error.
var imageDigestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

// shellMetacharacters are the ASCII characters that carry meaning to a shell or
// a shell-like interpreter. None of them is legal in an image reference, so
// their presence is a strong signal that the reference was not typed by an
// operator pulling an image.
const shellMetacharacters = ";|&$`\"'()<>{}\\[\\]*?!~#=%,"

// Sentinel errors for the image policy. They let a caller — and a test —
// classify a refusal without parsing its text, and every error ValidateImage
// returns wraps exactly one of them.
//
// The wrapped text names the reason and never the reference being refused.
// Plan 0.4.3 requires that a request payload never become executable text; a
// rejected reference echoed into a log line is a rejected reference a reader
// can mistake for a command, so it is left out entirely.
var (
	// ErrEmptyReference marks a reference that is empty or only whitespace.
	ErrEmptyReference = errors.New("docker: empty image reference")
	// ErrInvalidReference marks a reference that does not have the shape of an
	// image reference: an illegal or upper-case character, a path traversal, an
	// empty path segment, or a registry host with no repository.
	ErrInvalidReference = errors.New("docker: invalid image reference")
	// ErrRegistryNotAllowed marks a reference whose registry is not on this
	// host's registry allowlist, and is the answer a nil policy gives to every
	// reference.
	ErrRegistryNotAllowed = errors.New("docker: registry not in the allowlist")
	// ErrImageNotAllowed marks a reference that names an allowed registry but
	// is not matched by any entry of the image allowlist.
	ErrImageNotAllowed = errors.New("docker: image not permitted by the image allowlist")
)

// dockerHubRegistry is Docker Hub's canonical registry host, and the registry a
// reference with no host prefix resolves to.
const dockerHubRegistry = config.DefaultRegistry

// officialRepositoryPrefix is prefixed to a Docker Hub repository that names no
// namespace: "nginx" and "docker.io/nginx" both mean "docker.io/library/nginx".
const officialRepositoryPrefix = "library/"

// registryAliases maps the host names that mean the same registry to one
// canonical name. Docker Hub answers to all three — docker.io is the short
// form, index.docker.io the historical one and registry-1.docker.io the API
// endpoint the daemon actually calls — so an allowlist entry naming any of them
// admits a reference naming any other.
//
// The map is read-only after package initialisation.
var registryAliases = map[string]string{
	"docker.io":            dockerHubRegistry,
	"index.docker.io":      dockerHubRegistry,
	"registry-1.docker.io": dockerHubRegistry,
}

// Allowlist is the pull and inventory policy internal/config validated and
// client.go enforces: the registries an image may come from, the expressions an
// image reference must match whole, and the label filter that narrows which
// containers on a daemon this agent may see and act on.
//
// An Allowlist is immutable once NewAllowlist has returned, and safe for
// concurrent use: every field is read-only and the maps are never written
// again. Build one with NewAllowlist rather than with a composite literal — a
// zero Allowlist has an empty registry list and therefore refuses every image
// reference, which is the correct fail-closed default.
type Allowlist struct {
	// registries holds the canonical names of the registries an image may be
	// pulled from. Empty means refuse everything.
	registries map[string]struct{}
	// images are the compiled image-allowlist expressions. Empty means any
	// reference that passes the rest of ValidateImage.
	images []*regexp.Regexp
	// labels is the container label filter. Empty means the whole daemon.
	labels map[string]string
}

// NewAllowlist builds the policy from the docker block internal/config
// validated.
//
// The socket path in dl is deliberately not part of the policy: it names the
// daemon the client dials, not what may be done to it, so it stays with the
// client. The compiled image expressions are used exactly as config hands them
// over — this package never recompiles a pattern the config package already
// compiled.
//
// Registry entries are normalised here as well as in config.Validate: lower
// case, trailing "/" stripped, empty entries dropped, aliases folded onto
// Docker Hub's canonical name.
func NewAllowlist(dl config.DockerAllowlist) (*Allowlist, error) {
	policy := &Allowlist{
		registries: make(map[string]struct{}, len(dl.Registries)),
		labels:     make(map[string]string, len(dl.ContainerLabels)),
	}

	for _, registry := range dl.Registries {
		if canonical := canonicalRegistry(registry); canonical != "" {
			policy.registries[canonical] = struct{}{}
		}
	}
	if len(policy.registries) == 0 {
		// Defence in depth only, not a substitute for config.Validate, which
		// already rejects an empty registry_allowlist. A caller that built a
		// config.DockerAllowlist by hand cannot silently end up with a policy
		// that admits nothing when the operator never asked for that.
		policy.registries[dockerHubRegistry] = struct{}{}
	}

	for i, expression := range dl.Images {
		if expression == nil {
			// The index is named and the pattern is not: see the sentinel
			// comment above.
			return nil, fmt.Errorf("%w: image allowlist entry %d is not a compiled expression", ErrInvalidReference, i)
		}
		policy.images = append(policy.images, expression)
	}

	// Copied, not aliased: configuration is immutable (plan 0.14.1), so a
	// caller holding the config.DockerAllowlist must not be able to widen or
	// narrow this policy by writing to its own map afterwards.
	for key, value := range dl.ContainerLabels {
		policy.labels[key] = value
	}
	return policy, nil
}

// canonicalRegistry lowers a registry host, drops a trailing "/" and folds
// Docker Hub's aliases onto one name. It returns "" for an entry that names
// nothing.
func canonicalRegistry(host string) string {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), "/")
	if canonical, ok := registryAliases[host]; ok {
		return canonical
	}
	return host
}

// ValidateImage reports whether ref may be pulled on this host, returning nil
// when it may and an error wrapping one of this package's sentinels when it may
// not.
//
// The checks run in a fixed order so the reason is the first true one:
//
//  1. an empty or whitespace-only reference is ErrEmptyReference;
//  2. a reference the pattern refuses is ErrInvalidReference;
//  3. a "." or ".." path segment is ErrInvalidReference (path traversal), and
//     any empty path segment — a double separator, a leading or trailing one —
//     is ErrInvalidReference;
//  4. a registry that is not on the allowlist is ErrRegistryNotAllowed, and a
//     registry named with no repository after it is ErrInvalidReference;
//  5. a reference matched by no image allowlist entry is ErrImageNotAllowed.
//
// It fails closed in every direction. A nil receiver and a receiver with an
// empty registry list both refuse every reference, and no branch returns nil
// because a check could not be made.
func (a *Allowlist) ValidateImage(ref string) error {
	if a == nil {
		return fmt.Errorf("%w: no allowlist configured", ErrRegistryNotAllowed)
	}
	if strings.TrimSpace(ref) == "" {
		return fmt.Errorf("%w: reference is blank", ErrEmptyReference)
	}
	if !imageReferencePattern.MatchString(ref) {
		return fmt.Errorf("%w: %s", ErrInvalidReference, referenceDefectReason(ref))
	}

	// The pattern fixes the reference's shape, so the tag and the digest can be
	// cut off positionally: the only ':' it admits outside the digest is the
	// tag separator, and no '/' may follow either.
	path := referencePath(ref)
	segments := strings.Split(path, "/")
	for _, segment := range segments {
		if segment == "." || segment == ".." {
			return fmt.Errorf("%w: path traversal", ErrInvalidReference)
		}
	}
	for _, segment := range segments {
		if segment == "" {
			return fmt.Errorf("%w: empty path segment", ErrInvalidReference)
		}
	}

	registry, repository := resolveReference(path)
	if _, ok := a.registries[registry]; !ok {
		return fmt.Errorf("%w: registry host is not on docker.registry_allowlist", ErrRegistryNotAllowed)
	}
	if repository == "" {
		return fmt.Errorf("%w: registry host without a repository", ErrInvalidReference)
	}

	if len(a.images) == 0 {
		return nil
	}
	for _, expression := range a.images {
		// A whole-string match, never a substring one: an administrator's
		// unanchored entry must not silently widen the policy to anything that
		// happens to contain it, so the match has to start at 0 and end at the
		// end of the reference.
		if loc := expression.FindStringIndex(ref); loc != nil && loc[0] == 0 && loc[1] == len(ref) {
			return nil
		}
	}
	return fmt.Errorf("%w: no docker.image_allowlist entry matches the whole reference", ErrImageNotAllowed)
}

// referencePath strips the digest and then the tag from a reference that has
// already passed imageReferencePattern, leaving the registry and repository
// path.
func referencePath(ref string) string {
	path, _, _ := strings.Cut(ref, "@")
	path, _, _ = strings.Cut(path, ":")
	return path
}

// resolveReference splits a path into its registry and its repository. The
// first segment is a registry host only when it contains "." or ":" or equals
// "localhost"; anything else is a Docker Hub reference, and a Docker Hub
// repository with no namespace means the official "library" one.
//
// The registry is returned in canonical form, so aliases of Docker Hub compare
// equal however the reference spelled them. Note that the ':' in the first
// segment is a safety net rather than a live case: imageReferencePattern admits
// ':' only as the tag separator, so a registry carrying a port is refused
// before it reaches here, and adding one later cannot widen the policy through
// this branch.
func resolveReference(path string) (registry, repository string) {
	segments := strings.Split(path, "/")
	if first := segments[0]; strings.ContainsAny(first, ".:") || first == "localhost" {
		registry = canonicalRegistry(first)
		repository = strings.Join(segments[1:], "/")
	} else {
		registry = dockerHubRegistry
		repository = path
	}
	if registry == dockerHubRegistry && !strings.Contains(repository, "/") && repository != "" {
		repository = officialRepositoryPrefix + repository
	}
	return registry, repository
}

// referenceDefectReason names, in a short category phrase, what the reference
// pattern refused. The reference itself is never part of the phrase: a refused
// reference is request payload and must not travel into a log line or an API
// response where a reader could mistake it for a command.
func referenceDefectReason(ref string) string {
	switch {
	case strings.ContainsAny(ref, shellMetacharacters):
		// Ahead of the whitespace check on purpose: a payload such as
		// "; rm -rf /" carries both, and naming the metacharacter tells the
		// operator what actually matters about it.
		return "shell metacharacter"
	case strings.ContainsFunc(ref, isSpaceOrControl):
		return "whitespace or control character"
	case hasDefectiveDigest(ref):
		return "digest not 64 lower-case hex"
	case strings.ContainsFunc(ref, isUpper):
		return "uppercase character"
	default:
		return "illegal character"
	}
}

// hasDefectiveDigest reports whether ref carries a digest that is not exactly
// "sha256:" followed by 64 lower-case hex digits.
func hasDefectiveDigest(ref string) bool {
	_, digest, ok := strings.Cut(ref, "@")
	return ok && !imageDigestPattern.MatchString(digest)
}

// isSpaceOrControl reports whether r is an ASCII space or a control character.
// Image references are ASCII by construction, so the ASCII range is the whole
// of it; anything outside falls through to the generic illegal-character
// reason and is refused all the same.
func isSpaceOrControl(r rune) bool {
	return r <= 0x20 || r == 0x7f
}

// isUpper reports whether r is an upper-case ASCII letter. A repository name
// must be lower case, and a tag may hold upper case — a reference with an
// upper-case tag passes the pattern and never reaches this check.
func isUpper(r rune) bool {
	return r >= 'A' && r <= 'Z'
}

// Match reports whether a container carrying labels is inside the configured
// container label filter, and so may be listed, inspected, have its logs read
// or be acted on by this agent.
//
// An empty or nil filter matches every container. That is the documented
// default and the right behaviour on a real host, where the agent talks to its
// own daemon and owns all of it. A nil *Allowlist matches nothing: a missing
// policy refuses rather than widens.
//
// The filter is applied on list, inspect, logs and every action alike, not only
// on list. On the three simulated hosts each agent talks to the outer
// environment's single daemon, and container_label_filter (for example
// "fleetview.host=sim-a") is what stands in for the per-host daemon a real
// deployment has; filtering only the inventory would let an operator's action
// reach another host's container by naming its id.
//
// Every key and value of the filter must be present with exactly that value. A
// nil labels map therefore fails a non-empty filter. The result does not depend
// on map iteration order, because every pair must hold.
func (a *Allowlist) Match(labels map[string]string) bool {
	if a == nil {
		return false
	}
	if len(a.labels) == 0 {
		return true
	}
	if len(labels) == 0 {
		return false
	}
	for key, want := range a.labels {
		got, ok := labels[key]
		if !ok || got != want {
			return false
		}
	}
	return true
}

// LabelFilters returns the container label filter as sorted "key=value" pairs.
// client.go adds them to the daemon's own query filters so the narrowing
// happens server-side, and then re-checks Match in memory: the daemon's filter
// syntax is its own, and this agent does not rely on it for the boundary.
//
// An empty filter — and a nil *Allowlist — returns an empty slice, which adds
// nothing to a query.
func (a *Allowlist) LabelFilters() []string {
	if a == nil || len(a.labels) == 0 {
		return []string{}
	}
	pairs := make([]string, 0, len(a.labels))
	for key, value := range a.labels {
		pairs = append(pairs, key+"="+value)
	}
	sort.Strings(pairs)
	return pairs
}
