package config

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// containmentTempDir returns a temp directory with every symlink already
// resolved, so assertions can compare resolved paths literally.
func containmentTempDir(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	resolved, err := filepath.EvalSymlinks(base)
	if err != nil {
		t.Fatalf("resolve temp dir %s: %v", base, err)
	}
	return resolved
}

// containmentConfig builds a *Config whose only variable is the log source list
// under test; Validate fills every other field from its defaults.
func containmentConfig(stateDir string, sources ...LogSource) *Config {
	return &Config{
		BackendURL: "https://fleetview.example",
		HostID:     "01JQ8Z6T9K4M2X5V7B1C3D5E7F",
		TokenFile:  filepath.Join(stateDir, "agent.token"),
		StateDir:   stateDir,
		LogSources: sources,
	}
}

// mustWriteLogFile creates path and its parents and writes content to it.
func mustWriteLogFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent of %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// mustSymlinkLogPath creates link, creating its parents, pointing at target.
func mustSymlinkLogPath(t *testing.T, target, link string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatalf("create parent of %s: %v", link, err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s -> %s: %v", link, target, err)
	}
}

func TestResolveSymlinks(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(outside, "secret.log"), "secret\n")
	mustSymlinkLogPath(t, filepath.Join(outside, "secret.log"), filepath.Join(root, "esc.log"))
	mustSymlinkLogPath(t, outside, filepath.Join(root, "linkdir"))
	mustSymlinkLogPath(t, "loop-b", filepath.Join(root, "loop-a"))
	mustSymlinkLogPath(t, "loop-a", filepath.Join(root, "loop-b"))

	cases := []struct {
		name string
		path string
		want string
	}{
		{
			name: "plain existing file",
			path: filepath.Join(root, "app.log"),
			want: filepath.Join(root, "app.log"),
		},
		{
			name: "symlink to an outside target",
			path: filepath.Join(root, "esc.log"),
			want: filepath.Join(outside, "secret.log"),
		},
		{
			name: "file that does not exist yet",
			path: filepath.Join(root, "future.log"),
			want: filepath.Join(root, "future.log"),
		},
		{
			name: "missing leaf under a symlinked parent",
			path: filepath.Join(root, "linkdir", "future.log"),
			want: filepath.Join(outside, "future.log"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveSymlinks(tc.path)
			if err != nil {
				t.Fatalf("resolveSymlinks(%q) returned error: %v", tc.path, err)
			}
			if got != tc.want {
				t.Fatalf("resolveSymlinks(%q) = %q, want %q", tc.path, got, tc.want)
			}
		})
	}

	t.Run("symlink loop is reported, not swallowed", func(t *testing.T) {
		path := filepath.Join(root, "loop-a", "app.log")
		got, err := resolveSymlinks(path)
		if err == nil {
			t.Fatalf("resolveSymlinks(%q) = %q, want an error for a symlink loop", path, got)
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("resolveSymlinks(%q) error %v reports a missing path; a loop is not a missing path", path, err)
		}
	})
}

func TestValidateLogSourceSymlink(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	realRoot := filepath.Join(base, "real-root")
	rootAlias := filepath.Join(base, "root-alias")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(realRoot, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(outside, "secret.log"), "secret\n")
	mustSymlinkLogPath(t, filepath.Join(outside, "secret.log"), filepath.Join(root, "esc.log"))
	mustSymlinkLogPath(t, outside, filepath.Join(root, "linkdir"))
	mustSymlinkLogPath(t, realRoot, rootAlias)
	mustSymlinkLogPath(t, "loop-b", filepath.Join(root, "loop-a"))
	mustSymlinkLogPath(t, "loop-a", filepath.Join(root, "loop-b"))

	cases := []struct {
		name       string
		path       string
		roots      []string
		wantErr    bool
		wantSubstr []string
	}{
		{
			name:       "symlink inside the root pointing outside is refused",
			path:       filepath.Join(root, "esc.log"),
			roots:      []string{root},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "outside"},
		},
		{
			name:       "missing leaf under a symlinked parent that escapes is refused",
			path:       filepath.Join(root, "linkdir", "future.log"),
			roots:      []string{root},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "outside"},
		},
		{
			name:    "file that does not exist yet directly under the root is accepted",
			path:    filepath.Join(root, "future.log"),
			roots:   []string{root},
			wantErr: false,
		},
		{
			name:    "root that is a symlink accepts a path under its target",
			path:    filepath.Join(realRoot, "app.log"),
			roots:   []string{rootAlias},
			wantErr: false,
		},
		{
			name:    "root that is a symlink accepts a path spelled through it",
			path:    filepath.Join(rootAlias, "app.log"),
			roots:   []string{rootAlias},
			wantErr: false,
		},
		{
			name:       "root that is a symlink refuses a path outside its target",
			path:       filepath.Join(outside, "secret.log"),
			roots:      []string{rootAlias},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "outside"},
		},
		{
			name:       "symlink loop in the path is refused",
			path:       filepath.Join(root, "loop-a", "app.log"),
			roots:      []string{root},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "cannot be resolved"},
		},
		{
			name:       "symlink loop in an allowed root is refused",
			path:       filepath.Join(root, "app.log"),
			roots:      []string{filepath.Join(root, "loop-a")},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "cannot be resolved"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := containmentConfig(containmentTempDir(t), LogSource{ID: "app", Path: tc.path, AllowedRoots: tc.roots})
			err := cfg.Validate()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() = %v, want an error wrapping ErrInvalidConfig", err)
			}
			for _, want := range tc.wantSubstr {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("Validate() error %q does not mention %q", err.Error(), want)
				}
			}
		})
	}
}

func TestManagedLogSourceSymlink(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(outside, "secret.log"), "secret\n")
	mustSymlinkLogPath(t, filepath.Join(outside, "secret.log"), filepath.Join(root, "esc.log"))
	mustSymlinkLogPath(t, outside, filepath.Join(root, "linkdir"))
	mustSymlinkLogPath(t, root, filepath.Join(root, "alias-root"))

	receiver := containmentConfig(containmentTempDir(t), LogSource{
		ID:           "local",
		Path:         filepath.Join(root, "app.log"),
		AllowedRoots: []string{root},
	})
	if err := receiver.Validate(); err != nil {
		t.Fatalf("Validate() on the receiver = %v, want nil", err)
	}

	cases := []struct {
		name       string
		source     LogSource
		wantErr    bool
		wantSubstr []string
	}{
		{
			name:       "pushed path escaping its anchor through a symlink is refused",
			source:     LogSource{ID: "pushed", Path: filepath.Join(root, "esc.log"), AllowedRoots: []string{root}},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "outside the locally granted roots"},
		},
		{
			name:       "pushed path under an escaping symlinked parent is refused",
			source:     LogSource{ID: "pushed", Path: filepath.Join(root, "linkdir", "future.log"), AllowedRoots: []string{root}},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "outside the locally granted roots"},
		},
		{
			name:       "pushed allowed root that is a symlink escaping the anchor is refused",
			source:     LogSource{ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{filepath.Join(root, "linkdir")}},
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].allowed_roots[0]", "outside the locally granted roots"},
		},
		{
			name:    "pushed source inside the anchor is accepted",
			source:  LogSource{ID: "pushed", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root}},
			wantErr: false,
		},
		{
			name: "pushed root that is an in-anchor symlink is accepted",
			source: LogSource{
				ID:           "pushed",
				Path:         filepath.Join(root, "alias-root", "app.log"),
				AllowedRoots: []string{filepath.Join(root, "alias-root")},
			},
			wantErr: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next, rejected, err := receiver.ApplyManaged(SyncPayload{LogSources: []LogSource{tc.source}})
			if err != nil {
				t.Fatalf("ApplyManaged() = %v, want the push admitted with the entry refused", err)
			}
			if tc.wantErr {
				if len(next.LogSources) != 0 {
					t.Fatalf("ApplyManaged() log sources = %+v, want the refused entry left out", next.LogSources)
				}
				if len(rejected) != 1 {
					t.Fatalf("ApplyManaged() rejections = %+v, want the one refused entry", rejected)
				}
				for _, want := range tc.wantSubstr {
					if !strings.Contains(rejected[0].Reason, want) {
						t.Fatalf("rejection reason %q does not mention %q", rejected[0].Reason, want)
					}
				}
				return
			}
			if len(rejected) != 0 {
				t.Fatalf("ApplyManaged() rejected %+v, want the entry admitted", rejected)
			}
			if len(next.LogSources) != 1 || next.LogSources[0].Path != tc.source.Path {
				t.Fatalf("ApplyManaged() log sources = %+v, want the pushed source", next.LogSources)
			}
		})
	}
}

// TestValidateLogSourceRefusesNonRegularPath covers the filesystem half of log
// source validation. Containment says where a path lands and nothing about what
// sits there, so a directory strictly below a granted root used to pass
// validation, be pushed and be applied, and the tailer could only refuse it
// later at open time with no rejection for the operator to see. An existing
// path that is not a regular file is refused here with the field and its mode;
// a regular file and a path that does not exist yet are both still accepted,
// the second because a source may be configured before its file appears.
func TestValidateLogSourceRefusesNonRegularPath(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	dirPath := filepath.Join(root, "logs")
	if err := os.MkdirAll(dirPath, 0o755); err != nil {
		t.Fatalf("create %s: %v", dirPath, err)
	}
	fifoPath := filepath.Join(root, "app.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo %s: %v", fifoPath, err)
	}

	cases := []struct {
		name       string
		path       string
		wantErr    bool
		wantSubstr []string
	}{
		{
			name:       "existing directory below the root is refused",
			path:       dirPath,
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "not a regular file", "(mode d"},
		},
		{
			name:       "existing FIFO below the root is refused",
			path:       fifoPath,
			wantErr:    true,
			wantSubstr: []string{"log_sources[0].path", "not a regular file", "(mode p"},
		},
		{
			name:    "regular file below the root is accepted",
			path:    filepath.Join(root, "app.log"),
			wantErr: false,
		},
		{
			name:    "path that does not exist yet is accepted",
			path:    filepath.Join(root, "future.log"),
			wantErr: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := containmentConfig(containmentTempDir(t), LogSource{ID: "app", Path: tc.path, AllowedRoots: []string{root}})
			err := cfg.Validate()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() = %v, want an error wrapping ErrInvalidConfig", err)
			}
			for _, want := range tc.wantSubstr {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("Validate() error %q does not mention %q", err.Error(), want)
				}
			}
		})
	}
}

// TestManagedLogSourceRefusesNonRegularPath covers the same rule on the push
// path: a directory strictly inside the locally granted root passes the anchor
// check, so it is the entry rules that refuse it. The push reports it as one
// rejection naming the field, the entry's id and the mode, and admits the valid
// siblings around it.
func TestManagedLogSourceRefusesNonRegularPath(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(root, "access.log"), "inside\n")
	dirPath := filepath.Join(root, "logs")
	if err := os.MkdirAll(dirPath, 0o755); err != nil {
		t.Fatalf("create %s: %v", dirPath, err)
	}

	receiver := containmentConfig(containmentTempDir(t), LogSource{
		ID:           "local",
		Path:         filepath.Join(root, "app.log"),
		AllowedRoots: []string{root},
	})
	if err := receiver.Validate(); err != nil {
		t.Fatalf("Validate() on the receiver = %v, want nil", err)
	}

	next, rejected, err := receiver.ApplyManaged(SyncPayload{LogSources: []LogSource{
		{ID: "kept", Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root}},
		{ID: "dir", Path: dirPath, AllowedRoots: []string{root}},
		{ID: "also-kept", Path: filepath.Join(root, "access.log"), AllowedRoots: []string{root}},
	}})
	if err != nil {
		t.Fatalf("ApplyManaged() = %v, want the push admitted with the directory refused", err)
	}
	if len(next.LogSources) != 2 || next.LogSources[0].ID != "kept" || next.LogSources[1].ID != "also-kept" {
		t.Fatalf("admitted log sources = %+v, want the two valid siblings", next.LogSources)
	}
	if len(rejected) != 1 {
		t.Fatalf("rejections = %+v, want the one refused directory entry", rejected)
	}
	got := rejected[0]
	if got.List != ListLogSources || got.Index != 1 || got.ID != "dir" {
		t.Errorf("rejection = %+v, want list %q, index 1 and id %q", got, ListLogSources, "dir")
	}
	for _, want := range []string{"log_sources[1].path", "not a regular file", "(mode d"} {
		if !strings.Contains(got.Reason, want) {
			t.Errorf("rejection reason %q does not mention %q", got.Reason, want)
		}
	}
}

func TestResolveLogPath(t *testing.T) {
	base := containmentTempDir(t)
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	rootAlias := filepath.Join(base, "root-alias")
	mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
	mustWriteLogFile(t, filepath.Join(root, "real.log"), "real\n")
	mustWriteLogFile(t, filepath.Join(outside, "secret.log"), "secret\n")
	mustSymlinkLogPath(t, filepath.Join(root, "real.log"), filepath.Join(root, "current.log"))
	mustSymlinkLogPath(t, filepath.Join(outside, "secret.log"), filepath.Join(root, "esc.log"))
	mustSymlinkLogPath(t, outside, filepath.Join(root, "linkdir"))
	mustSymlinkLogPath(t, root, rootAlias)

	cases := []struct {
		name        string
		path        string
		roots       []string
		want        string
		wantContent string
		wantSubstr  []string
	}{
		{
			name:  "plain in-root path resolves to itself",
			path:  filepath.Join(root, "app.log"),
			roots: []string{root},
			want:  filepath.Join(root, "app.log"),
		},
		{
			name:        "in-root symlink resolves to its target",
			path:        filepath.Join(root, "current.log"),
			roots:       []string{root},
			want:        filepath.Join(root, "real.log"),
			wantContent: "real\n",
		},
		{
			name:  "file that does not exist yet resolves under its root",
			path:  filepath.Join(root, "future.log"),
			roots: []string{root},
			want:  filepath.Join(root, "future.log"),
		},
		{
			name:  "symlinked root resolves the path under the target",
			path:  filepath.Join(rootAlias, "app.log"),
			roots: []string{rootAlias},
			want:  filepath.Join(root, "app.log"),
		},
		{
			name:       "escaping symlink is refused",
			path:       filepath.Join(root, "esc.log"),
			roots:      []string{root},
			wantSubstr: []string{"outside its allowed_roots", filepath.Join(root, "esc.log")},
		},
		{
			name:       "missing leaf under an escaping symlinked parent is refused",
			path:       filepath.Join(root, "linkdir", "future.log"),
			roots:      []string{root},
			wantSubstr: []string{"outside its allowed_roots"},
		},
		{
			name:       "path outside the root is refused",
			path:       filepath.Join(outside, "secret.log"),
			roots:      []string{root},
			wantSubstr: []string{"outside its allowed_roots"},
		},
		{
			name:       "relative path is refused",
			path:       filepath.Join("relative", "app.log"),
			roots:      []string{root},
			wantSubstr: []string{"must be an absolute path"},
		},
		{
			name:       "path containing a .. element is refused",
			path:       root + "/../outside/secret.log",
			roots:      []string{root},
			wantSubstr: []string{`must not contain a ".." element`},
		},
		{
			name:       "empty root list is refused",
			path:       filepath.Join(root, "app.log"),
			roots:      nil,
			wantSubstr: []string{"no allowed_roots"},
		},
		{
			name:       "relative allowed root is refused",
			path:       filepath.Join(root, "app.log"),
			roots:      []string{"relative/root"},
			wantSubstr: []string{"must be an absolute path"},
		},
		{
			name:       "allowed root containing a .. element is refused",
			path:       filepath.Join(root, "app.log"),
			roots:      []string{root + "/../outside"},
			wantSubstr: []string{`must not contain a ".." element`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveLogPath(tc.path, tc.roots)
			if len(tc.wantSubstr) > 0 {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("ResolveLogPath(%q, %v) = (%q, %v), want an error wrapping ErrInvalidConfig", tc.path, tc.roots, got, err)
				}
				if got != "" {
					t.Fatalf("ResolveLogPath(%q, %v) returned path %q alongside an error", tc.path, tc.roots, got)
				}
				for _, want := range tc.wantSubstr {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("ResolveLogPath error %q does not mention %q", err.Error(), want)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveLogPath(%q, %v) returned error: %v", tc.path, tc.roots, err)
			}
			if got != tc.want {
				t.Fatalf("ResolveLogPath(%q, %v) = %q, want %q", tc.path, tc.roots, got, tc.want)
			}
			if tc.wantContent != "" {
				data, readErr := os.ReadFile(got)
				if readErr != nil {
					t.Fatalf("read resolved path %s: %v", got, readErr)
				}
				if string(data) != tc.wantContent {
					t.Fatalf("content of %s = %q, want %q", got, string(data), tc.wantContent)
				}
			}
		})
	}

	t.Run("symlink swapped in after a successful Validate is refused", func(t *testing.T) {
		dir := containmentTempDir(t)
		root := filepath.Join(dir, "root")
		outside := filepath.Join(dir, "outside")
		source := filepath.Join(root, "app.log")
		mustWriteLogFile(t, source, "inside\n")
		mustWriteLogFile(t, filepath.Join(outside, "secret.log"), "secret\n")

		cfg := containmentConfig(dir, LogSource{ID: "app", Path: source, AllowedRoots: []string{root}})
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() rejected an in-root path: %v", err)
		}

		if err := os.Remove(source); err != nil {
			t.Fatalf("remove %s: %v", source, err)
		}
		mustSymlinkLogPath(t, filepath.Join(outside, "secret.log"), source)

		got, err := ResolveLogPath(cfg.LogSources[0].Path, cfg.LogSources[0].AllowedRoots)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("ResolveLogPath() = (%q, %v), want an error wrapping ErrInvalidConfig", got, err)
		}
		if got != "" {
			t.Fatalf("ResolveLogPath() returned path %q alongside an error", got)
		}
		if !strings.Contains(err.Error(), "outside its allowed_roots") {
			t.Fatalf("ResolveLogPath() error %q does not name the containment failure", err.Error())
		}
	})
}

func TestWithinRoot(t *testing.T) {
	cases := []struct {
		name string
		root string
		path string
		want bool
	}{
		{name: "path inside the root", root: "/var/log", path: "/var/log/nginx/access.log", want: true},
		{name: "path equal to the root", root: "/var/log", path: "/var/log", want: true},
		{name: "sibling that shares a prefix", root: "/var/log", path: "/var/logger/x", want: false},
		{name: "path elsewhere", root: "/var/log", path: "/etc/passwd", want: false},
		{name: "filesystem root contains everything", root: "/", path: "/anything/at/all", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := withinRoot(tc.root, tc.path)
			if err != nil {
				t.Fatalf("withinRoot(%q, %q) returned error: %v", tc.root, tc.path, err)
			}
			if got != tc.want {
				t.Fatalf("withinRoot(%q, %q) = %v, want %v", tc.root, tc.path, got, tc.want)
			}
		})
	}

	t.Run("withinAnyRoot accepts a path in any root", func(t *testing.T) {
		got, err := withinAnyRoot([]string{"/var/log", "/srv/logs"}, "/srv/logs/app.log")
		if err != nil {
			t.Fatalf("withinAnyRoot returned error: %v", err)
		}
		if !got {
			t.Fatalf("withinAnyRoot = false, want true")
		}
	})

	t.Run("withinAnyRoot with no roots admits nothing", func(t *testing.T) {
		got, err := withinAnyRoot(nil, "/var/log/app.log")
		if err != nil {
			t.Fatalf("withinAnyRoot returned error: %v", err)
		}
		if got {
			t.Fatalf("withinAnyRoot = true, want false")
		}
	})

	t.Run("withinAnyRoot rejects a path in no root", func(t *testing.T) {
		got, err := withinAnyRoot([]string{"/srv/logs"}, "/var/log/app.log")
		if err != nil {
			t.Fatalf("withinAnyRoot returned error: %v", err)
		}
		if got {
			t.Fatalf("withinAnyRoot = true, want false")
		}
	})

	t.Run("withinRoot reports a symlink loop instead of accepting it", func(t *testing.T) {
		base := containmentTempDir(t)
		root := filepath.Join(base, "root")
		mustWriteLogFile(t, filepath.Join(root, "app.log"), "inside\n")
		mustSymlinkLogPath(t, "loop-b", filepath.Join(root, "loop-a"))
		mustSymlinkLogPath(t, "loop-a", filepath.Join(root, "loop-b"))
		got, err := withinRoot(root, filepath.Join(root, "loop-a", "app.log"))
		if err == nil {
			t.Fatalf("withinRoot = %v, want a resolution error", got)
		}
	})
}
