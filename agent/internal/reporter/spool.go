package reporter

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const (
	// DefaultSpoolMaxBytes bounds the on-disk spool at 64 MB and is applied when the caller
	// passes maxBytes <= 0. The spool holds reports only — log lines are buffered in memory
	// by internal/tailer's 1,000-line ring and never reach this file — and it is bounded
	// because the agent runs on every production server, where filling the filesystem is an
	// outage. 64 MB is the value a future change will be tempted to raise; raising it raises
	// the agent's footprint on every host it is installed on, so the ceiling stays here.
	DefaultSpoolMaxBytes int64 = 64 << 20

	// maxRecordBytes caps one record read back from the spool. A report is tens of
	// kilobytes, so this cap is not about legitimate reports: it stops a corrupt or
	// truncated line from making the reader allocate without limit. A record over the cap
	// is drained to its terminator, counted as dropped and reported, never buffered.
	maxRecordBytes = 1 << 20

	// spoolReadBufferBytes is the read buffer used to stream the records file. It is sized
	// above a typical report so most records arrive in one read; it is not the record-size
	// cap, because the reader keeps consuming across buffer refills until '\n'.
	spoolReadBufferBytes = 64 << 10

	spoolRecordsFile = "spool.ndjson"
	spoolRecordsTemp = "spool.ndjson.tmp"
	spoolDroppedFile = "spool_dropped"
	spoolDroppedTemp = "spool_dropped.tmp"

	// spoolDirMode keeps the state directory private to the agent's user and spoolFileMode
	// keeps both files in it unreadable to anyone else.
	spoolDirMode  = 0o700
	spoolFileMode = 0o600
)

// spoolNewline terminates every record in the records file. The terminator is the
// crash-safety mechanism: a process killed mid-append leaves a line without it, and
// OpenSpool discards that tail instead of parsing a truncated report.
var spoolNewline = []byte{'\n'}

// spoolFile is the handle the spool does its record I/O through. *os.File satisfies it. The
// interface exists because the failures that decide whether a half-written record survives —
// a short write, a write that fails after part of the payload landed, a Close or Truncate
// that reports an error — cannot be produced through the os package on a healthy
// filesystem, so the rollback and commit paths would otherwise rest on inspection alone.
type spoolFile interface {
	io.Reader
	io.Writer
	io.Closer
	Truncate(size int64) error
}

// spoolFilesystem is the set of filesystem operations whose failure the spool has to handle.
// The report sequence counter replaces its file and cleans up its temporary file through the
// same seam, for the same reason: a failed replace whose cleanup also fails cannot be produced
// on a healthy filesystem. A test replaces one field for the duration of its case and restores
// the whole value afterwards; production never assigns it.
type spoolFilesystem struct {
	openFile func(name string, flag int, perm os.FileMode) (spoolFile, error)
	rename   func(oldpath, newpath string) error
	remove   func(name string) error
}

// spoolFS is what the spool and the report sequence counter run those calls through. It holds
// the os package's own functions, so outside a test both perform os.OpenFile, os.Rename and
// os.Remove exactly as they would without the seam.
var spoolFS = spoolFilesystem{
	openFile: func(name string, flag int, perm os.FileMode) (spoolFile, error) {
		return os.OpenFile(name, flag, perm)
	},
	rename: os.Rename,
	remove: os.Remove,
}

// Spool is the agent's bounded queue of undelivered reports, kept on disk as NDJSON:
// <dir>/spool.ndjson holds one JSON report per line and <dir>/spool_dropped holds the
// number of reports dropped to stay within the cap.
//
// The contents are never held in memory — a full 64 MB spool read into [][]byte would alone
// exceed the agent's ~50 MB resident-set target — so every operation streams the file and
// keeps only the byte size and the record count. Records come back byte for byte as they
// were appended: ingest deduplicates a re-sent report by (host_id, sequence), and a
// re-stamped payload would no longer be recognised as the same report.
//
// Every exported method takes the spool's mutex and the package starts no goroutines, so the
// reporting loop and the recovery flush can share one *Spool safely.
//
// The records it warns about — a torn append repaired, an oversized record discarded, the cap
// exceeded, an unreadable drop counter, a stale temporary file — are the events an operator
// needs, so they travel through the logger the agent configured rather than through the
// package-level default. The agent's log is JSON on stderr and --log-level governs it
// (docs/agent.md), and only a record written through that handler reaches the journal in the
// shape and at the level the operator asked for.
//
// The path and error attributes those records carry name files under the spool directory,
// which sits under the state directory, so they are scrubbed through RedactToken and
// SafeErrorText before they are written (AAP §0.14.1: agent logs are always safe to paste).
type Spool struct {
	mu sync.Mutex

	dir         string
	recordsPath string
	droppedPath string
	maxBytes    int64
	logger      *slog.Logger
	// token is the agent token, held only to scrub the path and error attributes of the
	// records this spool writes: every path a record names sits under dir, which the reporter
	// opens under state_dir, and a state directory's path can carry the credential
	// (AAP §0.14.1: agent logs are always safe to paste). An empty token scrubs nothing.
	token string

	size    int64 // bytes the records file occupies on disk
	count   int   // complete records in the records file
	dropped int64 // reports dropped to stay within maxBytes that no accepted report has carried yet
	// claimed is the sum of the spool_dropped counts the records in the file carry: drops
	// already stamped on a payload the control plane has not accepted yet. It is derived
	// from the records file and recomputed when the spool opens, so no extra file can
	// disagree with it.
	claimed int64
}

// OpenSpool opens the spool kept in dir, creating the directory (0o700) and, when they are
// absent, the records file (0o600). A maxBytes of zero or less selects DefaultSpoolMaxBytes.
// A nil logger selects slog.Default(), so a caller that has not configured logging still
// gets the warnings through the one handler the process installed.
//
// The logger is a parameter rather than slog.Default() read at the point of use because the
// agent installs its own JSON handler on stderr with a level the --log-level flag sets, and
// never installs it as the default: a spool that logged through the package-level default
// would write Go's text format at the default handler's level, bypassing both the JSON
// contract docs/agent.md publishes and the level the operator asked for. The caller's logger
// is what keeps these records in the same stream and at the same level as the rest of the
// agent's (AAP §0.14.1).
//
// Configuration reaches the spool as primitives rather than as a *config.Config so a test can
// build a spool from t.TempDir() without fabricating a whole agent configuration; the caller
// holds the configuration and passes StateDir, SpoolMaxBytes, the agent's logger and the
// agent's token.
//
// The token is a parameter for the same reason the logger is: every path a spool record names
// sits under dir, which the reporter opens under state_dir, and state_dir's path can carry
// the agent token. A path attribute therefore takes RedactToken and an error attribute takes
// SafeErrorText, so a state directory whose path embeds the credential cannot put it on stderr
// through a spool record (AAP §0.14.1: agent logs are always safe to paste). An empty token,
// which a test with no credential passes, scrubs nothing and still bounds error text to
// maxErrorCauseBytes.
//
// Opening repairs what a killed process leaves behind: a record without its trailing '\n' is
// a torn append and is removed, as is a record longer than maxRecordBytes. At most one report
// is lost, and the next collection replaces it within one report interval.
func OpenSpool(dir string, maxBytes int64, logger *slog.Logger, token string) (*Spool, error) {
	if dir == "" {
		return nil, errors.New("spool open: directory is required")
	}
	if maxBytes <= 0 {
		maxBytes = DefaultSpoolMaxBytes
	}
	if err := os.MkdirAll(dir, spoolDirMode); err != nil {
		return nil, fmt.Errorf("spool open: create directory: %w", err)
	}
	s := &Spool{
		dir:         dir,
		recordsPath: filepath.Join(dir, spoolRecordsFile),
		droppedPath: filepath.Join(dir, spoolDroppedFile),
		maxBytes:    maxBytes,
		logger:      logger,
		token:       token,
	}
	s.removeStaleTemps()
	// The pending drop count is read before the records file is repaired: recovery adds the
	// records it discards to that count and persists the total, so loading it afterwards would
	// read back a value recovery had just written from zero, losing every drop the previous
	// process had not yet reported.
	if err := s.loadDropped(); err != nil {
		return nil, err
	}
	if err := s.recoverRecords(); err != nil {
		return nil, err
	}
	return s, nil
}

// log returns the logger the spool's records go through, falling back to the default one when
// the spool was opened without a logger — the same fallback Reporter.log makes, so a spool
// built without one still reports what it repaired rather than panicking.
func (s *Spool) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// recoverRecords measures the records file and compacts it if the previous process died
// mid-operation. A kill during Append leaves a line without its terminator; a kill during a
// rewrite leaves only the temporary file behind, because a rewrite becomes visible by rename
// and the live file is still the previous version.
func (s *Spool) recoverRecords() error {
	f, err := spoolFS.openFile(s.recordsPath, os.O_RDWR|os.O_CREATE, spoolFileMode)
	if err != nil {
		return fmt.Errorf("spool open: create records file: %w", err)
	}
	var (
		count   int
		size    int64
		carried int64
	)
	stats, serr := streamRecords(f, func(line []byte) (bool, error) {
		count++
		size += int64(len(line)) + 1
		carried += payloadDropped(line)
		return true, nil
	})
	if cerr := f.Close(); serr == nil {
		serr = cerr
	}
	if serr != nil {
		return fmt.Errorf("spool open: scan records: %w", serr)
	}

	if stats.tornTail || stats.oversized > 0 || stats.blank > 0 {
		if stats.tornTail {
			s.log().Warn("spool: discarded a report torn by an interrupted append", "path", RedactToken(s.token, s.recordsPath))
		}
		if stats.blank > 0 {
			s.log().Warn("spool: discarded empty lines in the records file", "path", RedactToken(s.token, s.recordsPath), "lines", stats.blank)
		}
		size, count, _, err = s.rewrite(0)
		if err != nil {
			return fmt.Errorf("spool open: compact records: %w", err)
		}
	}
	if stats.oversized > 0 {
		s.log().Warn("spool: discarded records over the per-record read limit",
			"path", RedactToken(s.token, s.recordsPath), "records", stats.oversized, "limit_bytes", maxRecordBytes)
		s.dropped += int64(stats.oversized)
		if err := s.persistDropped(); err != nil {
			return fmt.Errorf("spool open: %w", err)
		}
	}
	s.size = size
	s.count = count
	// The claims the surviving records carry: a rewrite above kept every well-formed
	// record, so the scan's total still describes the file on disk.
	s.claimed = carried
	return nil
}

// Append queues one report as a single line of the records file.
//
// A batch that is empty or carries a newline or carriage return is rejected before anything
// is written: the file holds one report per line, and an embedded newline would read back as
// two reports. A batch that cannot fit in an empty spool is rejected too, because no amount
// of dropping makes room for it.
//
// The record is written with a single write(2) of the payload followed by its '\n', so it is
// either whole with its terminator or visible to OpenSpool as a torn tail. There is no fsync
// per append: the failure this has to survive is a killed process rather than a power cut,
// and the page cache outlives the process — the terminator is what makes recovery exact, so
// an fsync would buy nothing here.
//
// When the record does not fit, the oldest whole records are dropped until it does, the drop
// count is incremented and persisted, and the surviving records plus the new one are written
// in a single streaming pass through the temporary file.
func (s *Spool) Append(batch []byte) error {
	if len(batch) == 0 {
		return errors.New("spool append: batch is empty")
	}
	if bytes.IndexByte(batch, '\n') >= 0 {
		return errors.New("spool append: batch contains a newline, which would split one report into two records")
	}
	if bytes.IndexByte(batch, '\r') >= 0 {
		return errors.New("spool append: batch contains a carriage return")
	}
	if len(batch) > maxRecordBytes {
		return fmt.Errorf("spool append: batch of %d bytes exceeds the %d byte per-record limit", len(batch), maxRecordBytes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	recordBytes := int64(len(batch)) + 1 // payload plus its terminator
	if recordBytes > s.maxBytes {
		return fmt.Errorf("spool append: batch of %d bytes cannot fit in a %d byte spool", len(batch), s.maxBytes)
	}
	if s.size+recordBytes <= s.maxBytes {
		if err := s.appendLocked(batch); err != nil {
			return err
		}
		s.claimed += payloadDropped(batch)
		return nil
	}

	freeBytes := s.size + recordBytes - s.maxBytes
	size, count, dropped, released, err := s.rewriteDroppingFront(freeBytes, batch)
	if err != nil {
		return fmt.Errorf("spool append: %w", err)
	}
	s.size = size
	s.count = count
	// The appended record's own claim adds to what the queued records carry, and every
	// record the rewrite pushed out releases the claim it carried: the control plane never
	// accepted those drops, so a later payload reports them again.
	s.claimed += payloadDropped(batch) - released
	if s.claimed < 0 {
		s.claimed = 0
	}
	if dropped > 0 {
		s.dropped += int64(dropped)
		s.log().Warn("spool: dropped the oldest reports to stay within the spool cap",
			"records_dropped", dropped, "pending_dropped", s.dropped, "max_bytes", s.maxBytes)
		// The rewrite has already put the new record in place, so a failure to persist the
		// counter does not undo the append: the in-memory count stays correct and the next
		// successful persist brings the file up to date.
		if err := s.persistDropped(); err != nil {
			return fmt.Errorf("spool append: %w", err)
		}
	}
	return nil
}

// appendLocked takes the plain path: one append-mode open and one write of the record with
// its terminator, which is all that is needed while the spool has room.
func (s *Spool) appendLocked(batch []byte) error {
	f, err := spoolFS.openFile(s.recordsPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, spoolFileMode)
	if err != nil {
		return fmt.Errorf("spool append: open records: %w", err)
	}
	line := make([]byte, len(batch)+1)
	copy(line, batch)
	line[len(batch)] = '\n'

	n, werr := f.Write(line)
	if werr == nil && n != len(line) {
		werr = io.ErrShortWrite
	}
	if werr != nil {
		// A partial write would leave a torn record that the next append would be glued to.
		// Rolling the file back to the size the queue had before this call keeps every line
		// in the file a whole record even when the disk is full.
		if terr := f.Truncate(s.size); terr != nil {
			werr = fmt.Errorf("%w (rollback truncate: %w)", werr, terr)
		}
		_ = f.Close() // the write error is the one worth reporting
		return fmt.Errorf("spool append: write record: %w", werr)
	}
	s.size += int64(len(line))
	s.count++
	if cerr := f.Close(); cerr != nil {
		return fmt.Errorf("spool append: close records: %w", cerr)
	}
	return nil
}

// Peek returns up to max of the oldest records, oldest first and byte-identical to what was
// appended, without removing them. This is what makes a bounded recovery flush correct: the
// flush sends records it has not acknowledged, so a failure halfway through loses nothing.
func (s *Spool) Peek(max int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peekLocked(max)
}

func (s *Spool) peekLocked(max int) ([][]byte, error) {
	if max <= 0 || s.count == 0 {
		return nil, nil
	}
	f, err := spoolFS.openFile(s.recordsPath, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("spool peek: open records: %w", err)
	}
	records := make([][]byte, 0, min(max, s.count))
	_, serr := streamRecords(f, func(line []byte) (bool, error) {
		records = append(records, line)
		return len(records) < max, nil
	})
	if cerr := f.Close(); serr == nil {
		serr = cerr
	}
	if serr != nil {
		return nil, fmt.Errorf("spool peek: read records: %w", serr)
	}
	return records, nil
}

// Ack removes the n oldest records once the caller's send succeeded. n <= 0 is a no-op and
// n >= Len() empties the file.
//
// The remainder is always rewritten through the temporary file and renamed into place rather
// than tracked with a head offset: an offset in memory is forgotten by a restart and would
// re-send already-acknowledged records, and an offset on disk is one more thing that can
// disagree with the records file. The cap bounds the spool, so the rewrite is small, and
// correctness beats cleverness here.
func (s *Spool) Ack(n int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ackLocked(n)
}

func (s *Spool) ackLocked(n int) error {
	if n <= 0 || s.count == 0 {
		return nil
	}
	if n >= s.count {
		if err := os.Truncate(s.recordsPath, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("spool ack: truncate records: %w", err)
		}
		s.size = 0
		s.count = 0
		s.claimed = 0
		return nil
	}
	size, count, released, err := s.rewrite(n)
	if err != nil {
		return fmt.Errorf("spool ack: %w", err)
	}
	s.size = size
	s.count = count
	// Every removed record takes its claim with it, whether it was accepted (the caller
	// acknowledges the drops against the pending total) or dropped (the drops return to
	// the pool a later payload reports from).
	s.claimed -= released
	if s.claimed < 0 {
		s.claimed = 0
	}
	return nil
}

// Drain returns up to max of the oldest records and removes exactly those, in one call, for
// callers that need no two-phase send. The recovery flush uses Peek and Ack instead, so a
// failed delivery leaves the records in place.
func (s *Spool) Drain(max int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	records, err := s.peekLocked(max)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, nil
	}
	if err := s.ackLocked(len(records)); err != nil {
		return nil, fmt.Errorf("spool drain: %w", err)
	}
	return records, nil
}

// Size is the number of bytes the records file occupies on disk.
func (s *Spool) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// Len is the number of complete records queued.
func (s *Spool) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// PendingDropped is the number of reports dropped to stay within the cap that no accepted
// report has carried yet. Part of that total may already sit on a record queued in the
// spool, which reports it when the control plane accepts it; ClaimableDropped is the part a
// new payload carries. The count is kept across restarts so no drop is forgotten.
func (s *Spool) PendingDropped() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropped
}

// ClaimableDropped is the number of dropped reports no accepted report and no queued record
// carries yet: PendingDropped less the spool_dropped counts the queued records already
// carry. A payload stamped with it reports each drop exactly once even when several payloads
// were spooled during one outage, and a claim returns here when its record leaves the spool
// unaccepted — refused permanently or dropped to stay within the cap.
func (s *Spool) ClaimableDropped() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	claimable := s.dropped - s.claimed
	if claimable < 0 {
		return 0
	}
	return claimable
}

// AckDropped subtracts the count a just-accepted report carried. The value floors at zero,
// which makes a duplicate acknowledgement harmless, and the new value is persisted so a
// restart neither re-reports a claimed drop nor forgets an outstanding one.
func (s *Spool) AckDropped(n int64) error {
	if n <= 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dropped == 0 {
		return nil
	}
	s.dropped -= n
	if s.dropped < 0 {
		s.dropped = 0
	}
	if err := s.persistDropped(); err != nil {
		return fmt.Errorf("spool ack dropped: %w", err)
	}
	return nil
}

// rewrite builds a new records file in the temporary file and renames it into place: the
// oldest skip records are dropped and every remaining well-formed record is copied byte for
// byte. It returns the new size, the new record count and the drop claims the skipped
// records carried. The caller holds s.mu.
func (s *Spool) rewrite(skip int) (size int64, count int, released int64, err error) {
	src, err := spoolFS.openFile(s.recordsPath, os.O_RDONLY, 0)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return 0, 0, 0, fmt.Errorf("open records: %w", err)
		}
		src = nil
	}
	tmp, err := createSpoolTemp(s.dir)
	if err != nil {
		if src != nil {
			_ = src.Close()
		}
		return 0, 0, 0, err
	}
	if src != nil {
		var skipped int
		_, serr := streamRecords(src, func(line []byte) (bool, error) {
			if skipped < skip {
				skipped++
				released += payloadDropped(line)
				return true, nil
			}
			if werr := tmp.writeRecord(line); werr != nil {
				return false, werr
			}
			size += int64(len(line)) + 1
			count++
			return true, nil
		})
		if cerr := src.Close(); serr == nil {
			serr = cerr
		}
		if serr != nil {
			tmp.discard()
			return 0, 0, 0, serr
		}
	}
	if cerr := tmp.commit(s.recordsPath); cerr != nil {
		return 0, 0, 0, cerr
	}
	return size, count, released, nil
}

// rewriteDroppingFront copies the records file through the temporary file, dropping the
// oldest whole records until at least freeBytes have been released, then appends
// appendRecord. It reports how many records were dropped and the drop claims those records
// carried. The caller holds s.mu and has already established that the record fits in an
// empty spool, so dropping every record always frees enough.
func (s *Spool) rewriteDroppingFront(freeBytes int64, appendRecord []byte) (size int64, count int, dropped int, released int64, err error) {
	src, err := spoolFS.openFile(s.recordsPath, os.O_RDONLY, 0)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return 0, 0, 0, 0, fmt.Errorf("open records: %w", err)
		}
		src = nil
	}
	tmp, err := createSpoolTemp(s.dir)
	if err != nil {
		if src != nil {
			_ = src.Close()
		}
		return 0, 0, 0, 0, err
	}
	if src != nil {
		var freed int64
		_, serr := streamRecords(src, func(line []byte) (bool, error) {
			if freed < freeBytes {
				freed += int64(len(line)) + 1
				dropped++
				released += payloadDropped(line)
				return true, nil
			}
			if werr := tmp.writeRecord(line); werr != nil {
				return false, werr
			}
			size += int64(len(line)) + 1
			count++
			return true, nil
		})
		if cerr := src.Close(); serr == nil {
			serr = cerr
		}
		if serr != nil {
			tmp.discard()
			return 0, 0, 0, 0, serr
		}
	}
	if appendRecord != nil {
		if werr := tmp.writeRecord(appendRecord); werr != nil {
			tmp.discard()
			return 0, 0, 0, 0, werr
		}
		size += int64(len(appendRecord)) + 1
		count++
	}
	if cerr := tmp.commit(s.recordsPath); cerr != nil {
		return 0, 0, 0, 0, cerr
	}
	return size, count, dropped, released, nil
}

// persistDropped writes the drop counter through a temporary file and renames it over the
// counter, so the file always holds a whole integer: a kill mid-write leaves the previous
// value rather than half of a number.
func (s *Spool) persistDropped() error {
	tmp := filepath.Join(s.dir, spoolDroppedTemp)
	data := []byte(strconv.FormatInt(s.dropped, 10))
	if err := os.WriteFile(tmp, data, spoolFileMode); err != nil {
		return fmt.Errorf("write drop counter: %w", err)
	}
	if err := spoolFS.rename(tmp, s.droppedPath); err != nil {
		if rerr := spoolFS.remove(tmp); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return fmt.Errorf("replace drop counter: %w (cleanup: %w)", err, rerr)
		}
		return fmt.Errorf("replace drop counter: %w", err)
	}
	return nil
}

// loadDropped restores the pending drop count. A missing counter means nothing was ever
// dropped. An unparsable one is logged and treated as zero rather than failing the open: a
// damaged counter must not stop the agent from spooling reports.
func (s *Spool) loadDropped() error {
	b, err := os.ReadFile(s.droppedPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("spool open: read drop counter: %w", err)
	}
	text := strings.TrimSpace(string(b))
	if text == "" {
		return nil
	}
	n, perr := strconv.ParseInt(text, 10, 64)
	if perr != nil || n < 0 {
		// The file's content is deliberately not logged: a corrupt counter may hold anything.
		s.log().Warn("spool: drop counter is unreadable, treating it as zero", "path", RedactToken(s.token, s.droppedPath))
		return nil
	}
	s.dropped = n
	return nil
}

// removeStaleTemps deletes temporary files a killed rewrite left behind. They carry no
// committed state — a rewrite becomes visible only by rename — so removing them is always
// safe, and leaving them would waste the bounded disk budget.
func (s *Spool) removeStaleTemps() {
	for _, name := range []string{spoolRecordsTemp, spoolDroppedTemp} {
		path := filepath.Join(s.dir, name)
		err := spoolFS.remove(path)
		switch {
		case err == nil:
			s.log().Warn("spool: removed a temporary file left by an interrupted rewrite", "path", RedactToken(s.token, path))
		case errors.Is(err, os.ErrNotExist):
		default:
			s.log().Warn("spool: could not remove a temporary file", "path", RedactToken(s.token, path), "error", SafeErrorText(s.token, err))
		}
	}
}

// streamStats is what streaming the records file found besides the records handed to the
// callback.
type streamStats struct {
	oversized int  // records past maxRecordBytes, discarded
	blank     int  // empty lines, discarded
	tornTail  bool // trailing bytes without a terminator, discarded
}

// streamRecords reads the records file oldest-first and hands every complete, well-formed
// record to fn; fn returns false to stop the scan. A bufio.Reader's ReadSlice is used rather
// than bufio.Scanner because Scanner refuses a line over 64 KiB, which a large report would
// trip; readRecord enforces maxRecordBytes instead. The slice handed to fn is its own copy,
// so a caller may keep it.
func streamRecords(r io.Reader, fn func(line []byte) (bool, error)) (streamStats, error) {
	var stats streamStats
	br := bufio.NewReaderSize(r, spoolReadBufferBytes)
	for {
		rec, err := readRecord(br)
		if err != nil {
			return stats, err
		}
		if rec.eof {
			return stats, nil
		}
		if !rec.terminated {
			stats.tornTail = true
			return stats, nil
		}
		if rec.oversized {
			stats.oversized++
			continue
		}
		if len(rec.line) == 0 {
			stats.blank++
			continue
		}
		keep, ferr := fn(rec.line)
		if ferr != nil {
			return stats, ferr
		}
		if !keep {
			return stats, nil
		}
	}
}

// recordRead is one step of reading the records file: line holds the record without its
// terminator, terminated is false when the file ended mid-record, oversized marks a record
// past the per-record cap whose bytes were discarded, and eof marks a clean end of file with
// nothing left to read.
type recordRead struct {
	line       []byte
	terminated bool
	oversized  bool
	eof        bool
}

// readRecord reads the next '\n'-terminated record from r. Once a record passes
// maxRecordBytes its bytes stop being buffered but are still drained to the terminator, so
// the allocation stays bounded while the file position still advances to the next record.
func readRecord(r *bufio.Reader) (recordRead, error) {
	var (
		line    []byte
		started bool
		over    bool
	)
	for {
		chunk, err := r.ReadSlice('\n')
		terminated := err == nil
		if len(chunk) > 0 {
			started = true
			if terminated {
				chunk = chunk[:len(chunk)-1]
			}
			if !over {
				if len(line)+len(chunk) > maxRecordBytes {
					over = true
					line = nil
				} else {
					line = append(line, chunk...)
				}
			}
		}
		switch {
		case terminated:
			return recordRead{line: line, terminated: true, oversized: over}, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if !started {
				return recordRead{eof: true}, nil
			}
			return recordRead{line: line, terminated: false, oversized: over}, nil
		default:
			return recordRead{}, fmt.Errorf("read record: %w", err)
		}
	}
}

// spoolTemp is the temporary file a rewrite builds before it replaces the live records file.
// Writing beside the live file and renaming keeps the swap atomic within one directory: a
// kill at any moment leaves either the old file or the new one, never a mixture.
type spoolTemp struct {
	path string
	f    spoolFile
}

func createSpoolTemp(dir string) (*spoolTemp, error) {
	path := filepath.Join(dir, spoolRecordsTemp)
	f, err := spoolFS.openFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, spoolFileMode)
	if err != nil {
		return nil, fmt.Errorf("create temporary records file: %w", err)
	}
	return &spoolTemp{path: path, f: f}, nil
}

// writeRecord writes one record with its terminator. Two writes suit a temporary file: it is
// discarded on any failure, so a torn line in it can never reach the live records file.
func (t *spoolTemp) writeRecord(line []byte) error {
	if _, err := t.f.Write(line); err != nil {
		return fmt.Errorf("write temporary record: %w", err)
	}
	if _, err := t.f.Write(spoolNewline); err != nil {
		return fmt.Errorf("terminate temporary record: %w", err)
	}
	return nil
}

// commit closes the temporary file and renames it over dst. A failure removes the temporary
// file so a failed rewrite leaves no debris beside the live records file.
func (t *spoolTemp) commit(dst string) error {
	if err := t.f.Close(); err != nil {
		_ = spoolFS.remove(t.path)
		return fmt.Errorf("close temporary records file: %w", err)
	}
	if err := spoolFS.rename(t.path, dst); err != nil {
		_ = spoolFS.remove(t.path)
		return fmt.Errorf("rename temporary records file into place: %w", err)
	}
	return nil
}

// discard closes and removes the temporary file on a failure path, where the caller is
// already reporting the error that brought it here.
func (t *spoolTemp) discard() {
	_ = t.f.Close()
	_ = spoolFS.remove(t.path)
}
