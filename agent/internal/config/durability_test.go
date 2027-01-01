package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// durability_test.go covers the durability contract of the effective
// configuration file: writeEffective creates the state directory privately,
// fsyncs the directory entry its rename landed in, leaves no temporary residue,
// and the payload it writes is what LoadEffective reads back. syncDirectory
// reports its own failure instead of swallowing it.

// testManagedPayload builds a payload exercising all three managed lists, each
// entry naming a real directory under root so the payload also passes Validate.
func testManagedPayload(root string) SyncPayload {
	return SyncPayload{
		LogSources: []LogSource{{
			ID:           "app",
			Path:         filepath.Join(root, "app.log"),
			AllowedRoots: []string{root},
		}},
		DeploymentTargets: []DeploymentTarget{{
			ID:          "app",
			RepoPath:    filepath.Join(root, "repo"),
			Remote:      "origin",
			Branch:      "main",
			ServiceKind: "systemd",
			ServiceName: "app.service",
		}},
		ServiceChecks: []ServiceCheck{{
			ID:     "nginx-tcp",
			Name:   "nginx tcp",
			Kind:   "tcp",
			Target: "127.0.0.1",
			Port:   8080,
		}},
	}
}

// assertOnlyEffectiveFile fails when the state directory holds anything other
// than the effective configuration file — in particular a leftover .tmp-* file.
func assertOnlyEffectiveFile(t *testing.T, stateDir string) {
	t.Helper()
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		t.Fatalf("read state dir %s: %v", stateDir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
		if strings.HasPrefix(entry.Name(), EffectiveConfigFileName+".tmp-") {
			t.Errorf("state dir %s still holds temporary file %q", stateDir, entry.Name())
		}
	}
	if len(entries) != 1 || entries[0].Name() != EffectiveConfigFileName {
		t.Errorf("state dir %s holds %v, want only %s", stateDir, names, EffectiveConfigFileName)
	}
}

func TestWriteEffectiveCreatesStateDirAndPersistsPayload(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	payload := testManagedPayload(root)

	if err := writeEffective(stateDir, payload); err != nil {
		t.Fatalf("writeEffective(%s): %v", stateDir, err)
	}

	dirInfo, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("stat state dir %s: %v", stateDir, err)
	}
	if !dirInfo.IsDir() {
		t.Fatalf("state dir %s is not a directory", stateDir)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Errorf("state dir %s mode = %04o, want 0700", stateDir, perm)
	}

	fileInfo, err := os.Stat(EffectivePath(stateDir))
	if err != nil {
		t.Fatalf("stat effective file %s: %v", EffectivePath(stateDir), err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("effective file mode = %04o, want 0600", perm)
	}

	got, err := LoadEffective(stateDir)
	if err != nil {
		t.Fatalf("LoadEffective(%s): %v", stateDir, err)
	}
	if !reflect.DeepEqual(got.LogSources, payload.LogSources) {
		t.Errorf("log sources = %+v, want %+v", got.LogSources, payload.LogSources)
	}
	if !reflect.DeepEqual(got.DeploymentTargets, payload.DeploymentTargets) {
		t.Errorf("deployment targets = %+v, want %+v", got.DeploymentTargets, payload.DeploymentTargets)
	}
	if !reflect.DeepEqual(got.ServiceChecks, payload.ServiceChecks) {
		t.Errorf("service checks = %+v, want %+v", got.ServiceChecks, payload.ServiceChecks)
	}
	assertOnlyEffectiveFile(t, stateDir)
}

func TestWriteEffectiveReplacesPreviousFile(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	first := testManagedPayload(root)
	second := SyncPayload{
		LogSources: []LogSource{{
			ID:           "access",
			Path:         filepath.Join(root, "access.log"),
			AllowedRoots: []string{root},
		}},
		ServiceChecks: []ServiceCheck{{
			ID:     "redis-tcp",
			Name:   "redis tcp",
			Kind:   "tcp",
			Target: "127.0.0.1",
			Port:   6379,
		}},
	}

	if err := writeEffective(stateDir, first); err != nil {
		t.Fatalf("first writeEffective(%s): %v", stateDir, err)
	}
	if err := writeEffective(stateDir, second); err != nil {
		t.Fatalf("second writeEffective(%s): %v", stateDir, err)
	}

	got, err := LoadEffective(stateDir)
	if err != nil {
		t.Fatalf("LoadEffective(%s): %v", stateDir, err)
	}
	if !reflect.DeepEqual(got.LogSources, second.LogSources) {
		t.Errorf("log sources = %+v, want the replacement %+v", got.LogSources, second.LogSources)
	}
	if !reflect.DeepEqual(got.DeploymentTargets, second.DeploymentTargets) {
		t.Errorf("deployment targets = %+v, want the replacement %+v", got.DeploymentTargets, second.DeploymentTargets)
	}
	if !reflect.DeepEqual(got.ServiceChecks, second.ServiceChecks) {
		t.Errorf("service checks = %+v, want the replacement %+v", got.ServiceChecks, second.ServiceChecks)
	}
	assertOnlyEffectiveFile(t, stateDir)
}

func TestWriteEffectiveUnwritableTargetLeavesNothingBehind(t *testing.T) {
	parent := t.TempDir()
	blocked := filepath.Join(parent, "state")
	const sentinel = "not a directory\n"
	if err := os.WriteFile(blocked, []byte(sentinel), 0o600); err != nil {
		t.Fatalf("create blocking file %s: %v", blocked, err)
	}

	err := writeEffective(blocked, testManagedPayload(parent))
	if err == nil {
		t.Fatalf("writeEffective(%s on a regular file) = nil, want an error", blocked)
	}
	if !strings.Contains(err.Error(), "write effective configuration") {
		t.Errorf("error = %q, want the %q prefix", err, "write effective configuration")
	}

	content, readErr := os.ReadFile(blocked)
	if readErr != nil {
		t.Fatalf("read blocking file %s: %v", blocked, readErr)
	}
	if string(content) != sentinel {
		t.Errorf("blocking file %s content = %q, want %q", blocked, content, sentinel)
	}

	entries, readErr := os.ReadDir(parent)
	if readErr != nil {
		t.Fatalf("read parent dir %s: %v", parent, readErr)
	}
	if len(entries) != 1 || entries[0].Name() != "state" {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Errorf("parent dir %s holds %v, want only the blocking file", parent, names)
	}
}

func TestApplySyncEffectivePersistsPayload(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "app.log"), []byte("line\n"), 0o600); err != nil {
		t.Fatalf("create app.log: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "access.log"), []byte("line\n"), 0o600); err != nil {
		t.Fatalf("create access.log: %v", err)
	}
	stateDir := filepath.Join(root, "state")

	cfg := &Config{
		BackendURL: "https://fleetview.example",
		HostID:     "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:  filepath.Join(t.TempDir(), "agent.token"),
		StateDir:   stateDir,
		LogSources: []LogSource{{
			ID:           "app",
			Path:         filepath.Join(root, "app.log"),
			AllowedRoots: []string{root},
		}},
		// The local file grants the checkout the payload below names, so the
		// pushed deployment target is admitted rather than refused.
		DeploymentTargets: testManagedPayload(root).DeploymentTargets,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate on the test configuration: %v", err)
	}

	payload := testManagedPayload(root)
	payload.LogSources = []LogSource{{
		ID:           "access",
		Path:         filepath.Join(root, "access.log"),
		AllowedRoots: []string{root},
	}}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal config.sync payload: %v", err)
	}

	next, rejected, err := cfg.ApplySync(encoded)
	if err != nil {
		t.Fatalf("ApplySync: %v", err)
	}
	if len(rejected) != 0 {
		t.Fatalf("ApplySync rejected %+v, want every pushed entry admitted", rejected)
	}
	if !reflect.DeepEqual(next.LogSources, payload.LogSources) {
		t.Errorf("adopted log sources = %+v, want %+v", next.LogSources, payload.LogSources)
	}

	got, err := LoadEffective(stateDir)
	if err != nil {
		t.Fatalf("LoadEffective(%s): %v", stateDir, err)
	}
	if !reflect.DeepEqual(got, payload) {
		t.Errorf("effective payload = %+v, want %+v", got, payload)
	}

	info, err := os.Stat(EffectivePath(stateDir))
	if err != nil {
		t.Fatalf("stat effective file %s: %v", EffectivePath(stateDir), err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("effective file mode = %04o, want 0600", perm)
	}
	assertOnlyEffectiveFile(t, stateDir)
}

func TestApplySyncEffectiveHoldsTheAdmittedSubset(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "app.log"), []byte("line\n"), 0o600); err != nil {
		t.Fatalf("create app.log: %v", err)
	}
	outside := t.TempDir()
	stateDir := filepath.Join(root, "state")

	cfg := &Config{
		BackendURL: "https://fleetview.example",
		HostID:     "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:  filepath.Join(t.TempDir(), "agent.token"),
		StateDir:   stateDir,
		LogSources: []LogSource{{
			ID:           "app",
			Path:         filepath.Join(root, "app.log"),
			AllowedRoots: []string{root},
		}},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate on the test configuration: %v", err)
	}

	accepted := SyncPayload{LogSources: cfg.LogSources}
	encoded, err := json.Marshal(accepted)
	if err != nil {
		t.Fatalf("marshal accepted payload: %v", err)
	}
	if _, rejected, err := cfg.ApplySync(encoded); err != nil {
		t.Fatalf("ApplySync of the accepted payload: %v", err)
	} else if len(rejected) != 0 {
		t.Fatalf("ApplySync of the accepted payload rejected %+v, want none", rejected)
	}

	// A push holding one anchored source and one source outside every granted
	// root applies only what it may: the refused entry is left out of the
	// configuration and out of the effective file, so a restart cannot resurrect
	// it, while the valid sibling is persisted as pushed.
	mixed := SyncPayload{LogSources: []LogSource{
		{
			ID:           "outside",
			Path:         filepath.Join(outside, "app.log"),
			AllowedRoots: []string{outside},
		},
		{
			ID:           "kept",
			Path:         filepath.Join(root, "kept.log"),
			AllowedRoots: []string{root},
		},
	}}
	encoded, err = json.Marshal(mixed)
	if err != nil {
		t.Fatalf("marshal mixed payload: %v", err)
	}
	next, rejected, err := cfg.ApplySync(encoded)
	if err != nil {
		t.Fatalf("ApplySync of the mixed payload: %v", err)
	}
	if len(rejected) != 1 || rejected[0].List != ListLogSources || rejected[0].ID != "outside" {
		t.Fatalf("rejections = %+v, want the one out-of-anchor source", rejected)
	}
	if len(next.LogSources) != 1 || next.LogSources[0].ID != "kept" {
		t.Errorf("adopted log sources = %+v, want only the kept source", next.LogSources)
	}

	stored, err := LoadEffective(stateDir)
	if err != nil {
		t.Fatalf("LoadEffective: %v", err)
	}
	if len(stored.LogSources) != 1 || stored.LogSources[0].ID != "kept" {
		t.Errorf("effective log sources = %+v, want only the admitted source", stored.LogSources)
	}
	assertOnlyEffectiveFile(t, stateDir)
}

func TestSyncDirectory(t *testing.T) {
	t.Run("existing directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := syncDirectory(dir); err != nil {
			t.Errorf("syncDirectory(%s) = %v, want nil", dir, err)
		}
	})
	t.Run("missing directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "absent")
		if err := syncDirectory(dir); err == nil {
			t.Errorf("syncDirectory(%s) = nil, want an error", dir)
		}
	})
}
