package tailer

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// positionsTestStart is the fixed instant every injected clock starts from, so
// no assertion in this file depends on the wall clock.
var positionsTestStart = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// positionsTestClock is an injected clock: the store records when it last wrote
// the positions file, so a test advances time instead of sleeping.
type positionsTestClock struct {
	now time.Time
}

// Now returns the clock's current instant in the shape openPositionStore wants.
func (c *positionsTestClock) Now() time.Time { return c.now }

// Advance moves the clock forward, never backwards.
func (c *positionsTestClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

// positionsDiscardLogger is a logger that writes nowhere, so a store's warnings
// about a test fixture's broken positions file do not clutter the test output.
func positionsDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// positionsNewStore opens a store over dir with a logger that discards its
// warnings, failing the test when the state directory cannot be created.
func positionsNewStore(t *testing.T, dir string, clock *positionsTestClock) *positionStore {
	t.Helper()
	now := time.Now
	if clock != nil {
		now = clock.Now
	}
	store, err := openPositionStore(dir, now, positionsDiscardLogger())
	if err != nil {
		t.Fatalf("openPositionStore(%s): %v", dir, err)
	}
	return store
}

// positionsWriteFile writes content to path, creating its parents.
func positionsWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("create parent of %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// positionsReadFile decodes a written positions file into the mapping it holds,
// failing the test when the file is absent or not the documented JSON object.
func positionsReadFile(t *testing.T, path string) map[string]Position {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read positions file %s: %v", path, err)
	}
	var decoded map[string]Position
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode positions file %s: %v\n%s", path, err, data)
	}
	return decoded
}

// positionsTempFiles lists any temporary positions file left in dir.
func positionsTempFiles(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "positions-*.json"))
	if err != nil {
		t.Fatalf("glob temp files in %s: %v", dir, err)
	}
	slices.Sort(matches)
	return matches
}

// TestPositionsPathJoinsTheStateDir pins the one place the positions file's
// location is computed, so a test asserting on the file and the store that
// writes it cannot disagree about where it lives.
func TestPositionsPathJoinsTheStateDir(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"/var/lib/fleetview":  "/var/lib/fleetview/positions.json",
		"/var/lib/fleetview/": "/var/lib/fleetview/positions.json",
		"/state//nested//":    "/state/nested/positions.json",
		"/":                   "/positions.json",
	}
	for dir, want := range cases {
		if got := positionsPath(dir); got != want {
			t.Errorf("positionsPath(%q) = %q, want %q", dir, got, want)
		}
	}
}

// TestOpenPositionStoreRequiresAStateDirectory proves a store cannot be opened
// without somewhere to keep its file.
func TestOpenPositionStoreRequiresAStateDirectory(t *testing.T) {
	t.Parallel()

	store, err := openPositionStore("", nil, nil)
	if err == nil {
		t.Fatalf("openPositionStore(\"\") returned store %+v, want an error", store)
	}
	if store != nil {
		t.Errorf("openPositionStore(\"\") returned store %+v beside the error, want nil", store)
	}
	if !strings.Contains(err.Error(), "state directory is required") {
		t.Errorf("error = %q, want it to name the missing state directory", err)
	}
}

// TestOpenPositionStoreCreatesAPrivateStateDirectory covers a first run: the
// state directory is created with the agent-only mode, no positions file is
// written before a position moves, and the store starts empty and non-nil.
func TestOpenPositionStoreCreatesAPrivateStateDirectory(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	dir := filepath.Join(root, "state")
	clock := &positionsTestClock{now: positionsTestStart}

	store := positionsNewStore(t, dir, clock)

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat state dir %s: %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dir)
	}
	if perm := info.Mode().Perm(); perm != positionDirMode {
		t.Errorf("state dir mode = %04o, want %04o", perm, positionDirMode)
	}
	if store.path != positionsPath(dir) {
		t.Errorf("store.path = %q, want %q", store.path, positionsPath(dir))
	}
	if store.dir != dir {
		t.Errorf("store.dir = %q, want %q", store.dir, dir)
	}
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("positions file stat error = %v, want %v: opening the store must not write a file",
			err, fs.ErrNotExist)
	}
	if got := store.snapshot(); got == nil || len(got) != 0 {
		t.Errorf("snapshot() = %v, want an empty non-nil map", got)
	}
}

// TestOpenPositionStoreReportsAnUncreatableStateDir covers the one failure the
// constructor returns: a state directory that cannot be created, here because a
// regular file stands where it would go.
func TestOpenPositionStoreReportsAnUncreatableStateDir(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	blocker := filepath.Join(root, "state")
	positionsWriteFile(t, blocker, "not a directory\n")

	store, err := openPositionStore(filepath.Join(blocker, "nested"), nil, positionsDiscardLogger())
	if err == nil {
		t.Fatalf("openPositionStore under a regular file returned store %+v, want an error", store)
	}
	if !strings.Contains(err.Error(), "create state directory") {
		t.Errorf("error = %q, want it to name the state directory it could not create", err)
	}
}

// TestOpenPositionStoreKeepsInjectedClockAndLogger proves a store opened with a
// clock and a logger consults them, and that the nil fallbacks of a store
// assembled by hand are the wall clock and the standard logger.
func TestOpenPositionStoreKeepsInjectedClockAndLogger(t *testing.T) {
	t.Parallel()

	clock := &positionsTestClock{now: positionsTestStart}
	logger := positionsDiscardLogger()
	store, err := openPositionStore(t.TempDir(), clock.Now, logger)
	if err != nil {
		t.Fatalf("openPositionStore: %v", err)
	}
	if got := store.clock(); !got.Equal(positionsTestStart) {
		t.Errorf("store.clock() = %s, want the injected %s", got, positionsTestStart)
	}
	if got := store.log(); got != logger {
		t.Errorf("store.log() = %p, want the injected logger %p", got, logger)
	}
	if got := store.lastWrite; !got.Equal(positionsTestStart) {
		t.Errorf("store.lastWrite = %s, want the opening instant %s", got, positionsTestStart)
	}

	// A nil clock and a nil logger select the wall clock and the standard
	// logger rather than leaving the store with nothing to call.
	defaulted, err := openPositionStore(t.TempDir(), nil, nil)
	if err != nil {
		t.Fatalf("openPositionStore with nil clock and logger: %v", err)
	}
	if defaulted.now == nil {
		t.Error("store opened with a nil clock has no clock")
	}
	if got := defaulted.log(); got != slog.Default() {
		t.Errorf("store opened with a nil logger logs through %p, want slog.Default() %p", got, slog.Default())
	}

	fallback := &positionStore{}
	if got := fallback.log(); got != slog.Default() {
		t.Errorf("zero store log() = %p, want slog.Default() %p", got, slog.Default())
	}
	before := time.Now()
	got := fallback.clock()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Errorf("zero store clock() = %s, want an instant between %s and %s", got, before, after)
	}
}

// TestOpenPositionStoreRemovesStaleTemps covers the litter a killed flush
// leaves: a temporary file matching the flush pattern is removed on open, while
// the positions file itself and unrelated files are left alone.
func TestOpenPositionStoreRemovesStaleTemps(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stale := []string{
		filepath.Join(dir, "positions-1234.json"),
		filepath.Join(dir, "positions-abc.json"),
	}
	for _, path := range stale {
		positionsWriteFile(t, path, "{}\n")
	}
	unrelated := filepath.Join(dir, "other.json")
	positionsWriteFile(t, unrelated, "keep\n")
	positionsWriteFile(t, positionsPath(dir), "{\n  \"/var/log/app.log\": {\"offset\": 3}\n}\n")

	store := positionsNewStore(t, dir, &positionsTestClock{now: positionsTestStart})

	for _, path := range stale {
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stale temp %s stat error = %v, want %v", path, err, fs.ErrNotExist)
		}
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Errorf("unrelated file %s: %v", unrelated, err)
	}
	if got := store.snapshot(); len(got) != 1 {
		t.Errorf("snapshot() = %v, want the one stored position", got)
	}
}

// TestOpenPositionStoreSurvivesAStaleTempItCannotRemove proves a temp file that
// cannot be deleted is reported at debug level and does not stop the store
// opening: a non-empty directory matching the temp pattern stays put.
func TestOpenPositionStoreSurvivesAStaleTempItCannotRemove(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	held := filepath.Join(dir, "positions-held.json")
	positionsWriteFile(t, filepath.Join(held, "inner"), "kept\n")

	store := positionsNewStore(t, dir, &positionsTestClock{now: positionsTestStart})
	if store == nil {
		t.Fatal("openPositionStore returned a nil store")
	}
	if _, err := os.Stat(held); err != nil {
		t.Errorf("undeletable temp %s: %v", held, err)
	}
}

// TestLoadStartsEmptyOnEveryUnusablePositionsFile walks the failures load()
// absorbs rather than returning: an absent file, an empty or blank file, JSON
// that is not the documented object, an empty object and an unreadable file. In
// every case the store opens empty and the next flush replaces the file with a
// readable one.
func TestLoadStartsEmptyOnEveryUnusablePositionsFile(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// obstructed marks a fixture whose unusable path is a directory, which
		// has to be cleared before the store can write over it.
		obstructed bool
		setup      func(t *testing.T, path string)
	}{
		{
			name:  "absent",
			setup: func(*testing.T, string) {},
		},
		{
			name: "empty file",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, "")
			},
		},
		{
			name: "whitespace only",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, " \n\t\n")
			},
		},
		{
			name: "corrupt JSON",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, "{not json\n")
			},
		},
		{
			name: "JSON of the wrong shape",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, "[]\n")
			},
		},
		{
			name: "empty object",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, "{}\n")
			},
		},
		{
			name: "null object",
			setup: func(t *testing.T, path string) {
				positionsWriteFile(t, path, "null\n")
			},
		},
		{
			name:       "unreadable",
			obstructed: true,
			setup: func(t *testing.T, path string) {
				if err := os.MkdirAll(path, 0o700); err != nil {
					t.Fatalf("create directory at %s: %v", path, err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := positionsPath(dir)
			tc.setup(t, path)

			clock := &positionsTestClock{now: positionsTestStart}
			store := positionsNewStore(t, dir, clock)
			if got := store.snapshot(); len(got) != 0 {
				t.Fatalf("snapshot() = %v, want an empty store after an unusable positions file", got)
			}

			if tc.obstructed {
				if err := os.RemoveAll(path); err != nil {
					t.Fatalf("clear the blocking directory %s: %v", path, err)
				}
			}

			// The store is usable: the next advance is persisted over whatever
			// was there.
			clock.Advance(positionFlushInterval)
			store.set("/var/log/app.log", Position{Device: 1, Inode: 2, Offset: 3})
			if err := store.close(); err != nil {
				t.Fatalf("close() after recovering from a %s positions file: %v", tc.name, err)
			}
			if got := positionsReadFile(t, path); got["/var/log/app.log"].Offset != 3 {
				t.Errorf("persisted positions = %v, want the advance recorded", got)
			}
		})
	}
}

// TestLoadReadsStoredPositionsAndIgnoresUnknownFields proves a positions file
// written by a later agent version stays readable: unknown fields inside a
// record are ignored, keys are cleaned the same way set cleans them, and an
// entry with no path is dropped.
func TestLoadReadsStoredPositionsAndIgnoresUnknownFields(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	positionsWriteFile(t, positionsPath(dir), `{
  "": {"device": 1, "inode": 2, "offset": 3},
  "/var/log//app.log": {
    "device": 7, "inode": 8, "offset": 9, "fingerprint": "fp-1", "size": 10,
    "field_from_a_later_version": "ignored"
  },
  "/var/log/other.log": {"offset": 4}
}
`)

	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	want := Position{Device: 7, Inode: 8, Offset: 9, Fingerprint: "fp-1", Size: 10}
	got, found := store.get("/var/log/app.log")
	if !found {
		t.Fatalf("get(/var/log/app.log) found nothing, want %+v", want)
	}
	if got != want {
		t.Errorf("get(/var/log/app.log) = %+v, want %+v", got, want)
	}
	if got, found := store.get("/var/log//app.log"); !found || got != want {
		t.Errorf("get(/var/log//app.log) = (%+v, %v), want the cleaned entry (%+v, true)", got, found, want)
	}
	if got, found := store.get("/var/log/other.log"); !found || got.Offset != 4 {
		t.Errorf("get(/var/log/other.log) = (%+v, %v), want the second stored position", got, found)
	}
	if snap := store.snapshot(); len(snap) != 2 {
		t.Errorf("snapshot() = %v, want exactly the two entries with a path", snap)
	}

	// The next write drops the field this version does not know.
	clock.Advance(positionFlushInterval)
	store.set("/var/log/third.log", Position{Offset: 11})
	if err := store.close(); err != nil {
		t.Fatalf("close(): %v", err)
	}
	data, err := os.ReadFile(positionsPath(dir))
	if err != nil {
		t.Fatalf("read positions file: %v", err)
	}
	if strings.Contains(string(data), "field_from_a_later_version") {
		t.Errorf("rewritten positions file still holds the unknown field:\n%s", data)
	}
	decoded := positionsReadFile(t, positionsPath(dir))
	if len(decoded) != 3 {
		t.Errorf("rewritten positions file holds %d entries, want 3", len(decoded))
	}
}

// TestSetAndGetCleanPathsAndCopySnapshots covers the in-memory contract: paths
// are cleaned to one key, an empty path is refused, a record is returned as it
// was stored including a zero identity, and a snapshot is a copy the caller
// cannot use to mutate the live map.
func TestSetAndGetCleanPathsAndCopySnapshots(t *testing.T) {
	t.Parallel()

	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, t.TempDir(), clock)

	app := Position{Device: 3, Inode: 4, Offset: 5, Fingerprint: "fp", Size: 6}
	store.set("/var/log//app.log", app)

	if got, found := store.get("/var/log/app.log"); !found || got != app {
		t.Errorf("get(/var/log/app.log) = (%+v, %v), want (%+v, true)", got, found, app)
	}
	if got, found := store.get("/var/log//app.log"); !found || got != app {
		t.Errorf("get(/var/log//app.log) = (%+v, %v), want the same cleaned entry", got, found)
	}
	if got, found := store.get(""); found || got != (Position{}) {
		t.Errorf("get(\"\") = (%+v, %v), want the zero position and false", got, found)
	}
	if got, found := store.get("/var/log/absent.log"); found || got != (Position{}) {
		t.Errorf("get(/var/log/absent.log) = (%+v, %v), want (zero, false)", got, found)
	}

	// A record with no identity is stored and returned verbatim: only the
	// reader decides that zero Device and Inode mean "start at offset 0".
	store.set("/var/log/zero.log", Position{Offset: 42})
	if got, found := store.get("/var/log/zero.log"); !found || got != (Position{Offset: 42}) {
		t.Errorf("get(/var/log/zero.log) = (%+v, %v), want (zero identity, offset 42, true)", got, found)
	}

	// An empty path names no file and is ignored rather than filed.
	store.set("", Position{Offset: 99})
	if got := store.snapshot(); len(got) != 2 {
		t.Errorf("snapshot() = %v, want the two named entries only", got)
	}

	snap := store.snapshot()
	delete(snap, "/var/log/app.log")
	snap["/injected"] = Position{Offset: 1}
	again := store.snapshot()
	if len(again) != 2 {
		t.Errorf("snapshot() after mutating a previous copy = %v, want the two stored entries", again)
	}
	if _, found := again["/var/log/app.log"]; !found {
		t.Error("snapshot() lost /var/log/app.log: a snapshot must be a copy, not the live map")
	}
	if _, found := again["/injected"]; found {
		t.Error("snapshot() carries /injected: a snapshot must be a copy, not the live map")
	}
}

// TestSetWritesNoMoreOftenThanTheFlushCadence proves the write amplification
// guard: an advance inside the cadence updates the store without touching the
// file, and the first advance past the cadence writes the whole map once.
func TestSetWritesNoMoreOftenThanTheFlushCadence(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	store.set("/var/log/app.log", Position{Device: 1, Inode: 2, Offset: 10})
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("positions file stat error = %v, want %v: a set inside the cadence must not write", err, fs.ErrNotExist)
	}
	if got, found := store.get("/var/log/app.log"); !found || got.Offset != 10 {
		t.Fatalf("get after a throttled set = (%+v, %v), want the advanced offset in memory", got, found)
	}

	clock.Advance(positionFlushInterval - time.Millisecond)
	store.set("/var/log/app.log", Position{Device: 1, Inode: 2, Offset: 20})
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("positions file stat error = %v, want %v: the cadence has not elapsed yet", err, fs.ErrNotExist)
	}

	clock.Advance(time.Millisecond)
	store.set("/var/log/app.log", Position{Device: 1, Inode: 2, Offset: 30})
	info, err := os.Stat(store.path)
	if err != nil {
		t.Fatalf("stat positions file after the cadence elapsed: %v", err)
	}
	if perm := info.Mode().Perm(); perm != positionFileMode {
		t.Errorf("positions file mode = %04o, want %04o", perm, positionFileMode)
	}
	decoded := positionsReadFile(t, store.path)
	if got := decoded["/var/log/app.log"]; got.Offset != 30 {
		t.Errorf("stored position = %+v, want offset 30", got)
	}
	if store.dirty {
		t.Error("store is still dirty after a successful write")
	}
	if got := positionsTempFiles(t, dir); len(got) != 0 {
		t.Errorf("temp files left behind after a flush: %v", got)
	}
}

// TestSetOnAZeroStoreInitialisesItsMap proves a store assembled without
// openPositionStore is usable rather than panicking on the first set: the map
// is created lazily and the advance is still persisted.
func TestSetOnAZeroStoreInitialisesItsMap(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := &positionStore{
		path:   positionsPath(dir),
		dir:    dir,
		now:    clock.Now,
		logger: positionsDiscardLogger(),
	}

	store.set("/var/log/app.log", Position{Offset: 7})

	if got, found := store.get("/var/log/app.log"); !found || got.Offset != 7 {
		t.Errorf("get after set on a zero store = (%+v, %v), want offset 7", got, found)
	}
	if _, err := os.Stat(store.path); err != nil {
		t.Errorf("stat positions file %s after the first set: %v", store.path, err)
	}
}

// TestRemoveForgetsOnlyTheNamedPath covers removal: one key goes, the rest
// stay, an absent path and an empty path change nothing, and the removal
// reaches disk at the next flush because it is subject to the same cadence as a
// set.
func TestRemoveForgetsOnlyTheNamedPath(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	clock.Advance(positionFlushInterval)
	store.set("/var/log/app.log", Position{Offset: 1})
	clock.Advance(positionFlushInterval)
	store.set("/var/log/other.log", Position{Offset: 2})
	if got := positionsReadFile(t, store.path); len(got) != 2 {
		t.Fatalf("stored positions = %v, want 2", got)
	}

	// The second set just wrote the file, so the removal falls inside the
	// cadence and reaches disk only at the next flush or at close.
	store.remove("/var/log/app.log")
	if got, found := store.get("/var/log/app.log"); found {
		t.Errorf("get(/var/log/app.log) = (%+v, true), want the removed entry gone", got)
	}
	if got, found := store.get("/var/log/other.log"); !found || got.Offset != 2 {
		t.Errorf("get(/var/log/other.log) = (%+v, %v), want the surviving entry: remove must only delete the path it is given", got, found)
	}
	if got := positionsReadFile(t, store.path); len(got) != 2 {
		t.Errorf("positions file after a throttled remove = %v, want the previous content", got)
	}

	store.remove("/var/log/absent.log")
	store.remove("")
	if got := store.snapshot(); len(got) != 1 {
		t.Errorf("snapshot() = %v, want only the surviving entry", got)
	}

	if err := store.close(); err != nil {
		t.Fatalf("close(): %v", err)
	}
	decoded := positionsReadFile(t, store.path)
	if len(decoded) != 1 {
		t.Errorf("positions file after close = %v, want the removed entry gone", decoded)
	}
	if _, found := decoded["/var/log/other.log"]; !found {
		t.Error("positions file lost /var/log/other.log across the removal of another path")
	}
}

// TestFlushOnlyWritesWhenDirtyAndForced pins flush's two guards: a clean store
// writes nothing even when forced, and a dirty store inside the cadence waits
// for the next advance or for close.
func TestFlushOnlyWritesWhenDirtyAndForced(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	if err := store.flush(false); err != nil {
		t.Errorf("flush(false) on a clean store = %v, want nil", err)
	}
	if err := store.flush(true); err != nil {
		t.Errorf("flush(true) on a clean store = %v, want nil", err)
	}
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("positions file stat error = %v, want %v: a clean store must write nothing", err, fs.ErrNotExist)
	}

	store.set("/var/log/app.log", Position{Offset: 5})
	if err := store.flush(false); err != nil {
		t.Errorf("flush(false) inside the cadence = %v, want nil", err)
	}
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("positions file stat error = %v, want %v: the cadence has not elapsed", err, fs.ErrNotExist)
	}

	if err := store.flush(true); err != nil {
		t.Fatalf("flush(true) on a dirty store = %v", err)
	}
	if _, err := os.Stat(store.path); err != nil {
		t.Fatalf("stat positions file after a forced flush: %v", err)
	}
	if store.dirty {
		t.Error("store is still dirty after a forced flush wrote it")
	}
}

// TestCloseForcesThePendingWrite covers the shutdown path: close flushes inside
// the cadence, so the offsets of the last couple of seconds survive a restart
// instead of waiting for an interval that never elapses.
func TestCloseForcesThePendingWrite(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	want := Position{Device: 9, Inode: 10, Offset: 11, Fingerprint: "fp", Size: 12}
	store.set("/var/log/app.log", want)
	if _, err := os.Stat(store.path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("positions file stat error = %v, want %v before close", err, fs.ErrNotExist)
	}

	if err := store.close(); err != nil {
		t.Fatalf("close(): %v", err)
	}
	decoded := positionsReadFile(t, store.path)
	if got := decoded["/var/log/app.log"]; got != want {
		t.Errorf("persisted position = %+v, want %+v", got, want)
	}
	if got := positionsTempFiles(t, dir); len(got) != 0 {
		t.Errorf("temp files left behind after close: %v", got)
	}
	if got := store.snapshot()["/var/log/app.log"]; got != want {
		t.Errorf("in-memory position after close = %+v, want %+v", got, want)
	}
}

// TestCloseReportsAFailedWriteAndKeepsTheStoreDirty covers the failure path of
// the atomic write: with a directory standing where the positions file goes the
// rename cannot land, so close reports the error, nothing is left behind, the
// in-memory position still stands and a second close tries again because the
// store stays dirty.
func TestCloseReportsAFailedWriteAndKeepsTheStoreDirty(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	// A directory at the positions file's path makes the rename that finishes
	// the atomic write fail, however the process runs.
	if err := os.MkdirAll(store.path, 0o700); err != nil {
		t.Fatalf("create blocking directory at %s: %v", store.path, err)
	}

	clock.Advance(positionFlushInterval)
	store.set("/var/log/app.log", Position{Offset: 21})

	if got, found := store.get("/var/log/app.log"); !found || got.Offset != 21 {
		t.Errorf("get after a failed write = (%+v, %v), want the advanced offset in memory", got, found)
	}
	if !store.dirty {
		t.Error("store is not dirty after a failed write, so the next advance would not retry it")
	}
	if got := positionsTempFiles(t, dir); len(got) != 0 {
		t.Errorf("temp files left behind after a failed write: %v", got)
	}

	for i := 1; i <= 2; i++ {
		err := store.close()
		if err == nil {
			t.Fatalf("close() call %d = nil, want the write error", i)
		}
		if !strings.Contains(err.Error(), positionsFileName) {
			t.Errorf("close() call %d error = %q, want it to name %s", i, err, positionsFileName)
		}
		if !store.dirty {
			t.Errorf("store became clean after close() call %d failed", i)
		}
	}

	// Once the obstruction is gone the retry lands the pending position.
	if err := os.Remove(store.path); err != nil {
		t.Fatalf("remove blocking directory: %v", err)
	}
	if err := store.close(); err != nil {
		t.Fatalf("close() after removing the obstruction: %v", err)
	}
	if got := positionsReadFile(t, store.path); got["/var/log/app.log"].Offset != 21 {
		t.Errorf("persisted positions = %v, want the pending offset 21", got)
	}
}

// TestWriteLockedRewritesTheWholeMap covers a second write over an existing
// positions file: the file is replaced whole, so a position removed in memory
// does not survive in the file.
func TestWriteLockedRewritesTheWholeMap(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	clock := &positionsTestClock{now: positionsTestStart}
	store := positionsNewStore(t, dir, clock)

	clock.Advance(positionFlushInterval)
	store.set("/var/log/app.log", Position{Device: 1, Inode: 2, Offset: 3, Fingerprint: "a", Size: 4})
	store.set("/var/log/other.log", Position{Device: 5, Inode: 6, Offset: 7, Fingerprint: "b", Size: 8})
	if err := store.close(); err != nil {
		t.Fatalf("first close(): %v", err)
	}
	if got := positionsReadFile(t, store.path); len(got) != 2 {
		t.Fatalf("stored positions = %v, want 2 entries", got)
	}

	store.remove("/var/log/app.log")
	if err := store.close(); err != nil {
		t.Fatalf("second close(): %v", err)
	}
	decoded := positionsReadFile(t, store.path)
	if len(decoded) != 1 {
		t.Fatalf("stored positions after removal = %v, want 1 entry", decoded)
	}
	if _, found := decoded["/var/log/other.log"]; !found {
		t.Errorf("stored positions = %v, want /var/log/other.log retained", decoded)
	}
}

// TestSyncDirectoryFsyncsAnExistingDirectory covers the directory fsync that
// makes the rename durable: an existing directory syncs, a missing one reports
// its error rather than claiming the flush is durable.
func TestSyncDirectoryFsyncsAnExistingDirectory(t *testing.T) {
	t.Parallel()

	if err := syncDirectory(t.TempDir()); err != nil {
		t.Errorf("syncDirectory(existing dir) = %v, want nil", err)
	}
	missing := filepath.Join(t.TempDir(), "absent")
	if err := syncDirectory(missing); err == nil {
		t.Errorf("syncDirectory(%s) = nil, want an error for a missing directory", missing)
	}
}

// TestCleanPositionPath covers the key a position is filed under: cleaning makes
// the spellings of one path one key, and an empty path is refused.
func TestCleanPositionPath(t *testing.T) {
	t.Parallel()

	cases := []struct {
		path string
		want string
		ok   bool
	}{
		{"", "", false},
		{"/var/log/app.log", "/var/log/app.log", true},
		{"/var/log//app.log", "/var/log/app.log", true},
		{"/var/log/./app.log", "/var/log/app.log", true},
		{"/var/log/sub/../app.log", "/var/log/app.log", true},
	}
	for _, tc := range cases {
		got, ok := cleanPositionPath(tc.path)
		if ok != tc.ok || got != tc.want {
			t.Errorf("cleanPositionPath(%q) = (%q, %v), want (%q, %v)", tc.path, got, ok, tc.want, tc.ok)
		}
	}
}
