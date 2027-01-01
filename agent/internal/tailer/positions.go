package tailer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fleetview/fleetview/agent/internal/reporter"
)

// Position is the persisted read position for one configured log path.
//
// Device and Inode are the identity pair taken from the file's stat (st.Dev,
// st.Ino). Identity, not the path, is what ties an offset to a file: a log that
// was rotated by rename-and-create is a different inode at the same path, and
// an offset carried across that boundary would skip or repeat lines. Offset is
// the number of bytes already consumed into the tailer's ring, Size the file
// size at the last read, and Fingerprint a hash of the file's first line — the
// fallback that catches an inode reused after the original file was deleted, so
// an offset is only trusted when both the identity pair and the fingerprint
// agree.
//
// A record whose Device and Inode are both zero holds no usable stored
// position: the reader starts that path at offset 0 rather than trusting an
// offset it cannot attribute to a file.
type Position struct {
	Device      uint64 `json:"device"`
	Inode       uint64 `json:"inode"`
	Offset      int64  `json:"offset"`
	Fingerprint string `json:"fingerprint"`
	Size        int64  `json:"size"`
}

const (
	// positionsFileName is the file inside state_dir that holds the persisted
	// read positions. Its JSON is a flat object mapping each cleaned absolute
	// log path to a Position — the mapping the contract names, with no wrapper
	// object, so the file can be read and edited by an operator inspecting it.
	positionsFileName = "positions.json"

	// positionFlushInterval is the shortest gap between two writes of the
	// positions file. A host with several busy log sources advances a position
	// on every batch it ships — many times a second — and rewriting the file per
	// advance is write amplification that buys nothing: the most a restart can
	// lose is the offsets of the last couple of seconds, which costs at most
	// those few seconds of lines being shipped a second time, and ingest
	// tolerates that. close() forces the pending write on shutdown.
	positionFlushInterval = 2 * time.Second

	// positionFileMode and positionDirMode keep the state directory and the
	// positions file private to the agent's user. The file names the paths and
	// offsets of every log source this host made readable to the agent — a map
	// of what an attacker would otherwise have to find — so it stays unreadable
	// to anyone but the agent even where the log files themselves are wider.
	positionFileMode os.FileMode = 0o600
	positionDirMode  os.FileMode = 0o700
)

// positionStore holds the per-path read positions in memory and persists them
// to <state_dir>/positions.json.
//
// The type is unexported and owned by the tailer: the store is an internal
// detail of how a position survives a restart, and callers reach it through
// Tailer.Positions(), which hands out a copy.
//
// The file is JSON object syntax mapping each cleaned absolute path to a
// Position. Decoding ignores unknown fields, so a positions file written by a
// later agent version stays readable here, and a field this version does not
// know is dropped the next time the file is written.
//
// Every field is guarded by mu: the read loop advances positions while a
// config.sync push may drop a source and the shutdown path flushes.
//
// token is the host's agent token, carried only so the debug diagnostics can
// scrub it from the state_dir-derived paths and errors they log: state_dir's
// path can itself embed the credential (AAP §0.14.1: agent logs are always safe
// to paste).
type positionStore struct {
	mu sync.Mutex

	path   string
	dir    string
	token  string
	now    func() time.Time
	logger *slog.Logger

	positions map[string]Position
	dirty     bool
	lastWrite time.Time
}

// positionsPath returns the path of the positions file inside stateDir. It is
// the only place that joins the two, so a test asserting on the file and the
// store that writes it cannot disagree about where it lives.
func positionsPath(stateDir string) string {
	return filepath.Join(stateDir, positionsFileName)
}

// openPositionStore loads the positions kept in stateDir and returns a store
// ready to serve reads. The directory is created (0o700) when it is absent, and
// an error is returned only when that directory cannot be created.
//
// Every other problem with the positions file — absent, empty, corrupt, a
// single record of the wrong shape, or unreadable — is a warning and an empty
// store, never an error. The agent runs on every production server and a bad
// offsets file must not stop it shipping logs; the cost of starting from offset
// 0 is that the host re-ships a file's tail once, which the operator never sees
// and which ingest absorbs.
//
// now is the clock and nil selects the wall clock; logger receives the
// warnings and nil selects slog.Default(). token is the host's agent token and
// is what the debug diagnostics scrub from the paths and errors they log; an
// empty token scrubs nothing.
func openPositionStore(stateDir, token string, now func() time.Time, logger *slog.Logger) (*positionStore, error) {
	if stateDir == "" {
		return nil, errors.New("tailer: positions store: state directory is required")
	}
	if now == nil {
		now = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(stateDir, positionDirMode); err != nil {
		return nil, fmt.Errorf("tailer: positions store: create state directory %s: %w", stateDir, err)
	}

	s := &positionStore{
		path:      positionsPath(stateDir),
		dir:       stateDir,
		token:     token,
		now:       now,
		logger:    logger,
		positions: make(map[string]Position),
		// The cadence runs from the moment the store opens, so starting the
		// agent does not by itself write the file before any position moved.
		lastWrite: now(),
	}
	s.removeStaleTemps()
	s.load()
	return s, nil
}

// load reads the positions file into the store. See openPositionStore for why
// no failure here is returned: the store ends empty and every source starts at
// offset 0.
//
// The warnings name the positions file rather than its path, because agent logs
// are meant to be safe to paste; the path and the underlying error go to the
// debug diagnostic that an operator running the agent with debug logging gets,
// with the path scrubbed of the agent token and the error text scrubbed and
// bounded (AAP §0.14.1).
func (s *positionStore) load() {
	data, err := os.ReadFile(s.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		s.log().Warn("tailer: no stored log positions; every source starts at offset 0", "file", positionsFileName)
		return
	case err != nil:
		s.log().Warn("tailer: stored log positions are unreadable; every source starts at offset 0", "file", positionsFileName)
		s.log().Debug("tailer: reading the positions file failed",
			"path", reporter.RedactToken(s.token, s.path), "error", reporter.SafeErrorText(s.token, err))
		return
	}
	if len(bytes.TrimSpace(data)) == 0 {
		s.log().Warn("tailer: stored log positions are empty; every source starts at offset 0", "file", positionsFileName)
		return
	}

	var decoded map[string]Position
	if err := json.Unmarshal(data, &decoded); err != nil {
		s.log().Warn("tailer: stored log positions are corrupt and were discarded; every source starts at offset 0", "file", positionsFileName)
		s.log().Debug("tailer: decoding the positions file failed",
			"path", reporter.RedactToken(s.token, s.path), "error", reporter.SafeErrorText(s.token, err))
		return
	}
	if len(decoded) == 0 {
		s.log().Warn("tailer: stored log positions hold no entries; every source starts at offset 0", "file", positionsFileName)
		return
	}
	for path, p := range decoded {
		key, ok := cleanPositionPath(path)
		if !ok {
			continue
		}
		s.positions[key] = p
	}
}

// removeStaleTemps deletes temporary files a killed flush left behind. A flush
// renames its temporary file onto the positions file, so anything still
// matching the pattern comes from a process that died between create and
// rename; the positions file itself is the last complete write, and these are
// litter that would otherwise accumulate over the life of the host.
func (s *positionStore) removeStaleTemps() {
	matches, err := filepath.Glob(filepath.Join(s.dir, "positions-*.json"))
	if err != nil {
		s.log().Debug("tailer: could not list stale positions temp files",
			"dir", reporter.RedactToken(s.token, s.dir), "error", reporter.SafeErrorText(s.token, err))
		return
	}
	for _, name := range matches {
		if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			s.log().Debug("tailer: could not remove a stale positions temp file",
				"path", reporter.RedactToken(s.token, name), "error", reporter.SafeErrorText(s.token, err))
		}
	}
}

// cleanPositionPath returns the key a position is filed under. Configured log
// paths are absolute (configuration validation requires it), so cleaning is all
// that is needed to make "/var/log//app.log" and "/var/log/app.log" the one file
// they are. An empty path names no file and is refused.
func cleanPositionPath(path string) (string, bool) {
	if path == "" {
		return "", false
	}
	return filepath.Clean(path), true
}

// get returns the stored position for path and whether one was stored. A record
// with no identity is returned as it was stored: the reader is what decides
// that zero Device and Inode mean "start at offset 0", because only the reader
// knows what it would otherwise do with the offset.
func (s *positionStore) get(path string) (Position, bool) {
	key, ok := cleanPositionPath(path)
	if !ok {
		return Position{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, found := s.positions[key]
	return p, found
}

// set records the position of path and persists it when the cadence allows.
//
// A write that fails is logged and deliberately not returned: set is called
// from the read loop, and a full disk or a read-only state directory must not
// stop the agent following logs. The store stays dirty and lastWrite stays
// where it was, so the next set or the next flush retries the write.
func (s *positionStore) set(path string, p Position) {
	key, ok := cleanPositionPath(path)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.positions == nil {
		// A store built without openPositionStore carries no map; one is made
		// here so the zero value is usable rather than a panic on the first set.
		s.positions = make(map[string]Position)
	}
	s.positions[key] = p
	s.dirty = true
	_ = s.flushLocked(false)
}

// remove forgets the position of path.
//
// Entries for paths that are no longer configured are never pruned in bulk, and
// a remove only ever deletes the path it is given. Pruning could drop the one
// position that places a rotated file correctly — it is precisely while a
// rotation is in flight that a source's path is briefly absent from what the
// agent can see — and a stale row costs a few dozen bytes of a private file.
func (s *positionStore) remove(path string) {
	key, ok := cleanPositionPath(path)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, found := s.positions[key]; !found {
		return
	}
	delete(s.positions, key)
	s.dirty = true
	_ = s.flushLocked(false)
}

// snapshot returns a copy of every stored position. The map is fresh, so the
// caller cannot mutate the live map through it; that is what lets
// Tailer.Positions() hand a copy to an operator or a test.
func (s *positionStore) snapshot() map[string]Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

// snapshotLocked copies the map for callers that already hold mu.
func (s *positionStore) snapshotLocked() map[string]Position {
	out := make(map[string]Position, len(s.positions))
	for path, p := range s.positions {
		out[path] = p
	}
	return out
}

// flush writes the positions file when the store has unsaved changes and either
// force is set or the cadence has elapsed. It returns the write error so a
// caller that can do something about it — close(), a test — sees it; the
// cadence-driven callers (set, remove) discard it after it has been logged.
func (s *positionStore) flush(force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked(force)
}

// flushLocked is flush for callers that already hold mu.
//
// A failed write leaves dirty set and lastWrite untouched, so the next set or
// flush tries again. The warning names the positions file rather than its path
// because agent logs are safe to paste; the path and the cause are a debug-level
// diagnostic, with the path scrubbed of the agent token and the error text
// scrubbed and bounded (AAP §0.14.1). The returned error carries the path,
// because it is the caller's to act on rather than a log line.
func (s *positionStore) flushLocked(force bool) error {
	if !s.dirty {
		return nil
	}
	now := s.clock()
	if !force && now.Sub(s.lastWrite) < positionFlushInterval {
		return nil
	}
	if err := s.writeLocked(); err != nil {
		s.log().Warn("tailer: could not persist log positions; the next advance retries", "file", positionsFileName)
		s.log().Debug("tailer: writing the positions file failed",
			"path", reporter.RedactToken(s.token, s.path), "error", reporter.SafeErrorText(s.token, err))
		return err
	}
	s.dirty = false
	s.lastWrite = now
	return nil
}

// close flushes whatever is unsaved at shutdown and returns the write error. A
// second call after a failed flush is harmless: the store is still dirty.
func (s *positionStore) close() error {
	return s.flush(true)
}

// writeLocked performs the atomic write: encode into a temporary file in the
// same directory, fsync it, rename it onto the positions file, then fsync the
// directory so the rename itself is durable.
//
// The temporary file lives in the same directory because rename(2) is atomic
// only within one filesystem, and the rename is what keeps a hard kill from
// leaving a truncated offsets file: the old file is complete until the new one
// is complete. A kill mid-write leaves the temporary file behind and the
// previous positions intact, which openPositionStore cleans up.
func (s *positionStore) writeLocked() error {
	tmp, err := os.CreateTemp(s.dir, "positions-*.json")
	if err != nil {
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	tmpName := tmp.Name()
	defer func() {
		// A successful rename has already moved the file away, so removing the
		// temporary name afterwards is a no-op on the happy path and the cleanup
		// on every failure path.
		_ = os.Remove(tmpName)
	}()

	// Narrow the file to the agent's user before any of its content lands: it
	// maps the paths and offsets of the log set the host made readable to the
	// agent.
	if err := tmp.Chmod(positionFileMode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s.snapshotLocked()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	if err := syncDirectory(s.dir); err != nil {
		return fmt.Errorf("write positions %s: %w", s.path, err)
	}
	return nil
}

// syncDirectory fsyncs a directory so a rename inside it survives a power cut.
// Without it the flush could return with the directory entry still pointing at
// the old file; with it the flush is complete when it returns.
func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// log returns the store's logger, falling back to the default one so a store
// assembled without openPositionStore still reports through the standard logger
// instead of failing on a nil call.
func (s *positionStore) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// clock returns the store's clock, falling back to the wall clock for the same
// reason.
func (s *positionStore) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}
