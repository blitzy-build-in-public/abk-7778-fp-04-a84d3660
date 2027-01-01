package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// limitsLogSources builds n distinct log sources inside root. Every entry
// satisfies every per-entry rule — unique id, absolute path inside the allowed
// root — so a rejected list can only have failed on the list cap.
func limitsLogSources(root string, n int) []LogSource {
	sources := make([]LogSource, n)
	for i := range sources {
		sources[i] = LogSource{
			ID:           fmt.Sprintf("source-%03d", i),
			Path:         filepath.Join(root, fmt.Sprintf("app-%03d.log", i)),
			AllowedRoots: []string{root},
		}
	}
	return sources
}

// limitsServiceChecks builds n distinct, individually valid service checks.
func limitsServiceChecks(n int) []ServiceCheck {
	checks := make([]ServiceCheck, n)
	for i := range checks {
		checks[i] = ServiceCheck{
			ID:     fmt.Sprintf("check-%03d", i),
			Kind:   "tcp",
			Target: "127.0.0.1",
			Port:   80,
		}
	}
	return checks
}

// limitsBaseConfig is a configuration that validates once the cap constants
// allow its own one local log source. Its anchor grants root, so a pushed log
// source inside root passes the anchor rule and reaches the list cap.
func limitsBaseConfig(root string) *Config {
	return &Config{
		BackendURL: "http://127.0.0.1:8000",
		HostID:     "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		StateDir:   filepath.Join(root, "state"),
		LogSources: []LogSource{{
			ID:           "local",
			Path:         filepath.Join(root, "local.log"),
			AllowedRoots: []string{root},
		}},
	}
}

// limitsAssertRejection asserts that an error is a configuration rejection
// naming the list and the cap.
func limitsAssertRejection(t *testing.T, err error, list string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a rejection naming %s, got nil", list)
	}
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("error %v does not wrap ErrInvalidConfig", err)
	}
	for _, want := range []string{list, "128"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q", err.Error(), want)
		}
	}
}

func TestValidateServiceChecksCap(t *testing.T) {
	if MaxServiceChecks != 128 {
		t.Fatalf("MaxServiceChecks = %d, want 128", MaxServiceChecks)
	}
	root := t.TempDir()

	atCap := limitsBaseConfig(root)
	atCap.ServiceChecks = limitsServiceChecks(MaxServiceChecks)
	if err := atCap.Validate(); err != nil {
		t.Fatalf("Validate with %d service_checks: %v", MaxServiceChecks, err)
	}

	overCap := limitsBaseConfig(root)
	overCap.ServiceChecks = limitsServiceChecks(MaxServiceChecks + 1)
	limitsAssertRejection(t, overCap.Validate(), "service_checks")

	// A pushed list of thousands — the shape the finding describes — is refused
	// before any entry is examined.
	thousands := limitsBaseConfig(root)
	thousands.ServiceChecks = limitsServiceChecks(4096)
	limitsAssertRejection(t, thousands.Validate(), "service_checks")

	// The cap must sit beside the entry checks, not mask them: a list of legal
	// length holding a duplicate id is still rejected by the entry check.
	dup := limitsBaseConfig(root)
	dup.ServiceChecks = limitsServiceChecks(MaxServiceChecks)
	dup.ServiceChecks[MaxServiceChecks-1].ID = dup.ServiceChecks[0].ID
	if err := dup.Validate(); err == nil || !strings.Contains(err.Error(), "already used") {
		t.Fatalf("Validate with a duplicate id at the cap = %v, want an already-used rejection", err)
	}
}

func TestValidateLogSourcesCap(t *testing.T) {
	if MaxLogSources != 128 {
		t.Fatalf("MaxLogSources = %d, want 128", MaxLogSources)
	}
	root := t.TempDir()

	atCap := limitsBaseConfig(root)
	atCap.LogSources = limitsLogSources(root, MaxLogSources)
	if err := atCap.Validate(); err != nil {
		t.Fatalf("Validate with %d log_sources: %v", MaxLogSources, err)
	}

	overCap := limitsBaseConfig(root)
	overCap.LogSources = limitsLogSources(root, MaxLogSources+1)
	limitsAssertRejection(t, overCap.Validate(), "log_sources")

	// A configured list of thousands — the shape the finding describes — is
	// refused before any entry is examined.
	thousands := limitsBaseConfig(root)
	thousands.LogSources = limitsLogSources(root, 4096)
	limitsAssertRejection(t, thousands.Validate(), "log_sources")

	// The cap must sit beside the entry checks, not mask them: a list of legal
	// length holding a duplicate id is still rejected by the entry check.
	dup := limitsBaseConfig(root)
	dup.LogSources = limitsLogSources(root, MaxLogSources)
	dup.LogSources[MaxLogSources-1].ID = dup.LogSources[0].ID
	if err := dup.Validate(); err == nil || !strings.Contains(err.Error(), "already used") {
		t.Fatalf("Validate with a duplicate id at the cap = %v, want an already-used rejection", err)
	}
}

// TestApplyRejectsOversizedPushedLists proves the caps hold for a config.sync
// push and not only for the startup YAML: a pushed list past the ceiling has
// its further entries refused with a reason naming the ceiling, the entries up
// to the cap are admitted, and the effective file holds that admitted subset.
func TestApplyRejectsOversizedPushedLists(t *testing.T) {
	root := t.TempDir()
	lists := []struct {
		name  string
		limit int
		build func(n int) SyncPayload
	}{
		{
			name:  "service_checks",
			limit: MaxServiceChecks,
			build: func(n int) SyncPayload {
				return SyncPayload{ServiceChecks: limitsServiceChecks(n)}
			},
		},
		{
			name:  "log_sources",
			limit: MaxLogSources,
			build: func(n int) SyncPayload {
				return SyncPayload{LogSources: limitsLogSources(root, n)}
			},
		},
	}
	for _, tc := range lists {
		t.Run(tc.name+"/at_cap_accepted", func(t *testing.T) {
			base := limitsBaseConfig(root)
			if err := base.Validate(); err != nil {
				t.Fatalf("base Validate: %v", err)
			}
			payload := tc.build(tc.limit)
			next, rejected, err := base.ApplyManaged(payload)
			if err != nil {
				t.Fatalf("ApplyManaged with %d %s: %v", tc.limit, tc.name, err)
			}
			if len(rejected) != 0 {
				t.Fatalf("ApplyManaged with %d %s rejected %+v, want none", tc.limit, tc.name, rejected)
			}
			if got := limitsAdmitted(next, tc.name); got != tc.limit {
				t.Errorf("admitted %d %s, want %d", got, tc.name, tc.limit)
			}
		})
		t.Run(tc.name+"/over_cap_rejected", func(t *testing.T) {
			base := limitsBaseConfig(root)
			if err := base.Validate(); err != nil {
				t.Fatalf("base Validate: %v", err)
			}
			for _, n := range []int{tc.limit + 1, 4096} {
				payload := tc.build(n)

				next, rejected, err := base.ApplyManaged(payload)
				if err != nil {
					t.Fatalf("ApplyManaged with %d %s: %v", n, tc.name, err)
				}
				if got := limitsAdmitted(next, tc.name); got != tc.limit {
					t.Errorf("admitted %d %s, want the cap of %d", got, tc.name, tc.limit)
				}
				if len(rejected) != n-tc.limit {
					t.Fatalf("rejected %d %s, want %d", len(rejected), tc.name, n-tc.limit)
				}
				limitsAssertCeilingReason(t, rejected, tc.name, tc.limit)

				body, marshalErr := json.Marshal(payload)
				if marshalErr != nil {
					t.Fatalf("marshal payload: %v", marshalErr)
				}
				applied, syncRejected, err := base.ApplySync(body)
				if err != nil {
					t.Fatalf("ApplySync with %d %s: %v", n, tc.name, err)
				}
				if got := limitsAdmitted(applied, tc.name); got != tc.limit {
					t.Errorf("ApplySync admitted %d %s, want the cap of %d", got, tc.name, tc.limit)
				}
				if len(syncRejected) != n-tc.limit {
					t.Fatalf("ApplySync rejected %d %s, want %d", len(syncRejected), tc.name, n-tc.limit)
				}
				stored, loadErr := LoadEffective(base.StateDir)
				if loadErr != nil {
					t.Fatalf("LoadEffective after the capped push: %v", loadErr)
				}
				if got := limitsAdmitted(&Config{LogSources: stored.LogSources, ServiceChecks: stored.ServiceChecks}, tc.name); got != tc.limit {
					t.Errorf("effective file holds %d %s, want the admitted cap of %d", got, tc.name, tc.limit)
				}
			}
		})
	}
}

// limitsAdmitted counts the entries of the list a case pushed that made it into
// the configuration.
func limitsAdmitted(cfg *Config, list string) int {
	if list == "service_checks" {
		return len(cfg.ServiceChecks)
	}
	return len(cfg.LogSources)
}

// limitsAssertCeilingReason checks that every over-cap rejection names its list
// and the ceiling, and that the entries are refused in pushed order from the
// first one past the cap.
func limitsAssertCeilingReason(t *testing.T, rejected []Rejection, list string, limit int) {
	t.Helper()
	for i, entry := range rejected {
		if entry.List != list {
			t.Fatalf("rejection %d names list %q, want %q", i, entry.List, list)
		}
		if want := limit + i; entry.Index != want {
			t.Fatalf("rejection %d names index %d, want the pushed index %d", i, entry.Index, want)
		}
		if !strings.Contains(entry.Reason, strconv.Itoa(limit)) {
			t.Fatalf("rejection %d reason %q does not name the ceiling %d", i, entry.Reason, limit)
		}
	}
}
