// Package tailer follows the log files an administrator configured on a host
// and ships the lines it reads to the control plane.
//
// Three properties shape the package. First, it opens only the paths its
// configuration names, and it re-proves at every open that the path still lies
// inside that source's allowed_roots: the control plane can push log sources,
// and the agent is the only component holding host privilege, so the guard has
// to be the agent's own (AAP §0.4.3). Second, a followed file is identified by
// its device and inode plus a fingerprint of its first line, so a
// rename-and-create rotation is followed across the descriptor already held and
// an inode reused after the original was unlinked is recognised instead of
// trusted (AAP §0.2.1). Third, its memory is bounded: at most 1,000 lines per
// source in a ring, 8 KiB of text per line, and nothing spooled to disk — the
// 64 MB on-disk spool belongs to reports (AAP N2). A line is shipped as the
// file carries it: before its text is capped, only the bytes the control plane
// refuses in a shipped line are replaced with U+FFFD — a NUL byte, a DEL byte
// and every invalid UTF-8 byte (each byte of a CESU-8 encoded surrogate
// included). A tab, a carriage return or an ANSI escape is ordinary log content
// and goes through verbatim, because the control plane refuses only a NUL, a
// DEL and an unpaired surrogate. A batch the control plane refuses is dropped
// rather than retried, so the agent never ships a byte the control plane would
// refuse: one such line would otherwise take every line it was packed with out
// of that host's log pipeline.
//
// Lines reach the control plane as batches on POST /api/v1/agent/logs,
// authenticated with the host's agent token. A batch the control plane cannot
// take right now stays in the ring and is retried with the shared exponential
// backoff; a batch it rejects outright is dropped rather than retried, because
// a request the control plane refused will be refused again.
package tailer

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/reporter"
)

// Bounds, paths and durations. Each value is either fixed by the plan or sized
// against a limit the plan states; the comment on each names which.
const (
	// logsPath is the ingest path every batch is posted to. It is a constant
	// rather than configuration because it is part of the agent's contract with
	// the control plane (AAP §0.7.3).
	logsPath = "/api/v1/agent/logs"

	// logSchemaVersion is the version of the batch envelope. Reports carry the
	// same schema_version field, so the control plane can evolve the two
	// payloads independently.
	logSchemaVersion = 1

	// defaultPollInterval is how often a follow loop looks for new bytes.
	// It is short because the tail surface promises new lines within two
	// seconds (AAP §0.7.5), and one stat per source twice a second costs
	// nothing beside the read it enables.
	defaultPollInterval = 500 * time.Millisecond
	// minPollInterval is the floor a configured poll interval is raised to: a
	// tighter loop would spin on stat for a file that changes far less often.
	minPollInterval = 100 * time.Millisecond
	// maxPollInterval is the ceiling a configured poll interval is lowered to:
	// a tail that looks less often than every five seconds reads as a stalled
	// view rather than a live one.
	maxPollInterval = 5 * time.Second

	// defaultBatchInterval is the shortest gap between two shipped batches. The
	// control plane allows 60 log batches a minute per host (AAP §0.7.3), which
	// is one per second: the limit is a property of the host, so it is enforced
	// once per agent rather than once per source.
	defaultBatchInterval = 1 * time.Second

	// defaultMaxBatchLines bounds one batch: 500 lines of at most 8 KiB is about
	// 4 MB, the largest request body the agent will build.
	defaultMaxBatchLines = 500
	// defaultMaxLineBytes caps one line's text. It is sized for the backend's
	// message_size column and for the 50 MB resident-set ceiling the agent
	// promises (AAP N2): one source emitting megabyte-long lines must not turn
	// the ring into hundreds of megabytes.
	defaultMaxLineBytes = 8192
	// defaultRingLines is the plan's 1,000-line ring per source (AAP §0.4.2).
	defaultRingLines = 1000

	// defaultHTTPTimeout bounds one HTTP attempt when the caller supplies no
	// client of its own.
	defaultHTTPTimeout = 10 * time.Second
	// shipTimeout bounds one batch delivery attempt whatever the client's own
	// timeout is, so a dial to a black-holed backend cannot hold a source's
	// follow loop for longer than ten seconds.
	shipTimeout = 10 * time.Second

	// readBufferBytes is the bufio.Reader size over a followed file. There is
	// one per source, so it stays modest.
	readBufferBytes = 64 << 10

	// errorBodyPreviewBytes is how much of a failing response is copied out to
	// decode the control plane's error envelope. The body is drained in full
	// either way, so the connection can be reused; the preview is parsed and
	// never logged, so neither a proxy's HTML error page nor a validation error
	// that echoes the submitted lines can put application log content into the
	// agent's own log, which an operator is meant to be able to paste (AAP
	// §0.14.1).
	errorBodyPreviewBytes = 512

	// errorCodeBytes and errorMessageBytes bound the two envelope fields the
	// debug record keeps out of a failing response. The code is a short stable
	// identifier the product names; the message is free text the control plane
	// composed, and bounded so it cannot become the agent's log.
	errorCodeBytes    = 64
	errorMessageBytes = 160

	// errorCauseBytes bounds the transport error text a record carries. What
	// http.Client hands back is a *url.Error: its text names the operation and
	// the backend URL, and a proxy or a transport that echoed the Authorization
	// header could put the agent token into it. The text is therefore scrubbed
	// of the token through reporter.RedactToken before it is bounded, and the
	// bound runs last: a cut landing inside the token would leave a prefix that
	// no longer matches the whole-token scrub. The bound keeps a deeply wrapped
	// chain from bloating or fragmenting the agent's own log (AAP §0.14.1).
	errorCauseBytes = 200

	// fingerprintProbeBytes and fingerprintHexLength give the first-line
	// fingerprint its shape: at most 256 bytes read from offset 0, hashed with
	// SHA-256 and kept to 16 hex characters. Sixty-four bits is ample to tell
	// two generations of one log apart while keeping the positions file small.
	fingerprintProbeBytes = 256
	fingerprintHexLength  = 16

	// levelScanBytes is how far into a line the level heuristic looks. Log
	// formats put the level near the front; scanning the whole line would match
	// the word "error" in a message body.
	levelScanBytes = 80

	// readSinceMaxLines and readSinceMaxBytes bound one backfill read: 2,000
	// lines or 256 KiB of them, whichever comes first.
	readSinceMaxLines = 2000
	readSinceMaxBytes = 256 << 10

	// truncationMarker is appended to a line whose text was cut at MaxLineBytes,
	// so a truncated line is visibly truncated rather than silently shorter.
	truncationMarker = " …[truncated]"
)

// The fixed level set every shipped line's Level is drawn from.
const (
	levelDebug    = "debug"
	levelInfo     = "info"
	levelWarn     = "warn"
	levelError    = "error"
	levelCritical = "critical"
	levelFatal    = "fatal"
)

// Sentinel errors. Every refusal of a log source wraps one of them, so a caller
// asserts the class with errors.Is.
var (
	// errSourceInvalid marks a source the agent can never follow: a definition
	// with no id, an id that is not a positive decimal integer, no path, a
	// relative path or an allowed root that is not a clean absolute path, and a
	// path that exists and names something other than a regular file — a
	// directory, a FIFO, a socket or a device. It is a refusal, not a transient
	// failure: the agent will not read such a source.
	errSourceInvalid = errors.New("tailer: invalid log source")
	// errSourceNotAllowed marks a path that does not lie inside its source's
	// allowed_roots. It is a refusal, not a transient failure: the file may be
	// perfectly readable and the agent will not open it.
	errSourceNotAllowed = errors.New("tailer: log path outside its allowed_roots")
)

// levelPattern matches one recognised level token as a whole word. The token
// list is the union of the vocabularies the common text log formats use; every
// match is normalised into levelNames' fixed set. The leading word boundary is
// what stops "information" from reading as INFO and "errors_total" from reading
// as an error line.
var levelPattern = regexp.MustCompile(`(?i)\b(DEBUG|INFO|NOTICE|WARN(?:ING)?|ERR(?:OR)?|CRIT(?:ICAL)?|FATAL|ALERT|EMERG(?:ENCY)?)\b`)

// levelNames maps a matched token, upper-cased, to the fixed level set. The
// three tokens with no direct member are folded onto the nearest one: a notice
// is informational, an alert is at least critical, and an emergency is fatal.
var levelNames = map[string]string{
	"DEBUG":     levelDebug,
	"INFO":      levelInfo,
	"NOTICE":    levelInfo,
	"WARN":      levelWarn,
	"WARNING":   levelWarn,
	"ERROR":     levelError,
	"ERR":       levelError,
	"CRIT":      levelCritical,
	"CRITICAL":  levelCritical,
	"FATAL":     levelFatal,
	"ALERT":     levelCritical,
	"EMERG":     levelFatal,
	"EMERGENCY": levelFatal,
}

// Source is the configuration shape of one followed log file. It is an alias
// rather than a parallel type so that the configuration's LogSource and the
// tailer's Source are one type: there is nothing to convert, nothing to keep in
// step, and no second parsed struct for a pushed source to disagree with.
type Source = config.LogSource

// Line is one log line as it is shipped to the control plane.
//
// Message carries the complete original line, prefix included: the backend
// re-parses the timestamp and the level out of that text, so stripping the
// prefix here would lose them. Offset is read-position metadata for the agent
// and is never sent on the wire, which is what the json:"-" tag says.
type Line struct {
	// Seq is the per-source ordinal of the line within this process's lifetime,
	// starting at 1. It is ordering and gap metadata, not a deduplication key:
	// the control plane does not deduplicate log lines.
	Seq int64 `json:"seq"`
	// TS is the instant the line was read, in UTC. It is the read timestamp and
	// not the line's own timestamp, which the backend takes from the text.
	TS time.Time `json:"ts"`
	// Level is one of debug, info, warn, error, critical or fatal.
	Level string `json:"level"`
	// Message is the original line text with each NUL byte, each DEL byte and
	// each invalid UTF-8 byte replaced by U+FFFD, capped at MaxLineBytes with a
	// marker. Every other byte — a tab, an ESC, another C0 control, ordinary
	// unicode — is carried verbatim, because a line is stored as the file
	// carries it.
	Message string `json:"message"`
	// Offset is the byte position in the file where this line starts.
	Offset int64 `json:"-"`
}

// Options is everything a Tailer needs to run. Every zero value selects the
// documented default, so an Options literal carries only what it changes and a
// test can shrink a bound to drive a case without waiting on the clock.
type Options struct {
	// BackendURL is the control plane's base URL; batches go to its
	// /api/v1/agent/logs path. It must parse as an http or https URL.
	BackendURL string
	// HostID is the id the control plane issued for this host. It is sent as
	// X-Fleetview-Host-Id and in the batch body.
	HostID string
	// Token is the per-host agent token, sent as a Bearer credential. It is
	// never logged, by this package or by the error text it returns.
	Token string
	// StateDir holds the persisted read positions. The directory is created
	// when it is absent.
	StateDir string
	// HTTPClient carries out the batch requests. A nil client becomes one with
	// a ten-second timeout.
	HTTPClient *http.Client
	// Logger receives the tailer's records. Nil selects slog.Default().
	Logger *slog.Logger
	// Now is the clock: line timestamps, the batch cadence and the backoff
	// spacing all read it. Tests inject one so nothing waits on the wall clock.
	Now func() time.Time
	// PollInterval is how often a follow loop looks for new bytes, clamped to
	// [100ms, 5s]. The default is 500ms.
	PollInterval time.Duration
	// BatchInterval is the shortest gap between two shipped batches across
	// every source on this host. The default of one second is the control
	// plane's 60 batches per minute.
	BatchInterval time.Duration
	// MaxBatchLines bounds one batch. The default is 500.
	MaxBatchLines int
	// MaxLineBytes bounds one line's text before it is truncated. The default is
	// 8192.
	MaxLineBytes int
	// RingLines is the per-source ring capacity. The default is the plan's
	// 1,000 lines.
	RingLines int
}

// Tailer follows configured log sources and ships what it reads. A Tailer is
// built once by New and shared by the agent: several Follow goroutines may run
// at the same time, and the only state they share is the batch gate and the
// positions store, both of which guard themselves.
type Tailer struct {
	opts Options

	store  *positionStore
	client *http.Client
	logger *slog.Logger
	now    func() time.Time

	logsURL string
	gate    batchGate
}

// New returns a Tailer ready to follow log sources.
//
// It validates the three options the tailer cannot work without — a parseable
// http or https BackendURL, a HostID to attribute batches to and a StateDir to
// keep read positions in — fills every unset bound with its documented default,
// and opens the positions store. Errors are wrapped, so a caller can tell a
// rejected option from a state directory it could not create.
func New(opts Options) (*Tailer, error) {
	opts.BackendURL = strings.TrimSpace(opts.BackendURL)
	parsed, err := url.Parse(opts.BackendURL)
	if err != nil {
		return nil, fmt.Errorf("tailer: backend URL %q: %w", opts.BackendURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("tailer: backend URL %q must be an http or https URL", opts.BackendURL)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("tailer: backend URL %q has no host", opts.BackendURL)
	}
	if opts.HostID == "" {
		return nil, errors.New("tailer: host id is required")
	}
	if strings.TrimSpace(opts.StateDir) == "" {
		return nil, errors.New("tailer: state directory is required")
	}

	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	opts.PollInterval = clampPollInterval(opts.PollInterval)
	if opts.BatchInterval <= 0 {
		opts.BatchInterval = defaultBatchInterval
	}
	if opts.MaxBatchLines <= 0 {
		opts.MaxBatchLines = defaultMaxBatchLines
	}
	if opts.MaxLineBytes <= 0 {
		opts.MaxLineBytes = defaultMaxLineBytes
	}
	if opts.RingLines <= 0 {
		opts.RingLines = defaultRingLines
	}

	store, err := openPositionStore(opts.StateDir, opts.Token, opts.Now, opts.Logger)
	if err != nil {
		return nil, fmt.Errorf("tailer: open positions store: %w", err)
	}

	return &Tailer{
		opts:    opts,
		store:   store,
		client:  opts.HTTPClient,
		logger:  opts.Logger,
		now:     opts.Now,
		logsURL: strings.TrimRight(opts.BackendURL, "/") + logsPath,
		gate:    batchGate{interval: opts.BatchInterval},
	}, nil
}

// clock returns the tailer's clock, falling back to the wall clock so a Tailer
// assembled without New still reports a time instead of calling a nil function.
func (t *Tailer) clock() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

// log returns the tailer's logger, falling back to the default one for the same
// reason clock falls back to the wall clock.
func (t *Tailer) log() *slog.Logger {
	if t.logger != nil {
		return t.logger
	}
	return slog.Default()
}

// redact removes the agent token from text that came from outside this package,
// so a control-plane message or a proxy's error page that echoed the
// Authorization header can never put the credential into the agent's log (AAP
// §0.14.1: agent logs are always safe to paste). It is the same scrub the
// reporter applies to its own outbound-derived text: both packages call
// reporter.RedactToken, so the agent's two HTTP clients treat the credential
// identically.
func (t *Tailer) redact(text string) string {
	return reporter.RedactToken(t.opts.Token, text)
}

// clampPollInterval applies the default and the [minPollInterval,
// maxPollInterval] bounds to a configured poll interval.
func clampPollInterval(d time.Duration) time.Duration {
	switch {
	case d <= 0:
		return defaultPollInterval
	case d < minPollInterval:
		return minPollInterval
	case d > maxPollInterval:
		return maxPollInterval
	default:
		return d
	}
}

// Follow tails one configured log source until ctx is cancelled, and then
// returns nil.
//
// It returns a non-nil error only for a source definition the agent can never
// follow — no id, an id that is not a positive decimal integer, no path, a
// relative path, or a path outside the source's allowed_roots — and that error
// satisfies errors.Is against errSourceInvalid or errSourceNotAllowed.
// Everything else is a condition to wait out: a file that does not exist yet, a
// file that disappears mid-rotation, a permission the host administrator has
// not granted yet, a control plane that is down.
// Each is logged once per transition and retried on the next poll, because the
// agent runs on every production server and a log file must never be the reason
// it stops.
func (t *Tailer) Follow(ctx context.Context, src Source) error {
	if err := validateSource(src); err != nil {
		return err
	}

	f := t.newFollower(src)
	defer t.release(f)

	interval := t.opts.PollInterval
	if interval <= 0 {
		interval = defaultPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := t.poll(ctx, f); err != nil {
			t.logPollError(f, err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// ReadSince returns at most maxLines complete lines starting at byte offset in
// src's file. It is the bounded backfill behind the control channel's logs.read
// handler, and it is strictly read-only: it never touches the positions store,
// never moves Follow's read cursor, and does no truncation or rotation
// bookkeeping, because the live follower alone owns those.
//
// The allowed_roots guard runs first, on exactly the rule Follow enforces, and
// the open is the same guarded one, so a backfill cannot read a path the
// follower would refuse nor open a directory or another non-regular file the
// follower will not follow. A non-positive
// maxLines means the hard ceiling of 2,000 lines, and the lines returned also
// stay within 256 KiB of file bytes because the byte cap is applied between
// lines: the last line returned may carry the total up to one line past it.
// Each Line's Seq is its 1-based ordinal within the returned window and its
// Offset is the byte position the line starts at. A clean end of file returns
// (nil, nil), and ctx is honoured between lines.
func (t *Tailer) ReadSince(ctx context.Context, src Source, offset int64, maxLines int) ([]Line, error) {
	if maxLines <= 0 || maxLines > readSinceMaxLines {
		maxLines = readSinceMaxLines
	}
	if offset < 0 {
		offset = 0
	}

	file, err := openAllowedPath(src, src.Path)
	if err != nil {
		if errors.Is(err, errSourceInvalid) || errors.Is(err, errSourceNotAllowed) {
			return nil, err
		}
		return nil, fmt.Errorf("tailer: open log source %s: %w", src.ID, err)
	}
	defer func() {
		_ = file.Close()
	}()

	if offset > 0 {
		if _, err := file.Seek(offset, io.SeekStart); err != nil {
			return nil, fmt.Errorf("tailer: seek log source %s: %w", src.ID, err)
		}
	}

	reader := bufio.NewReaderSize(file, readBufferBytes)
	lines := make([]Line, 0, min(maxLines, 64))
	var pending []byte
	cursor := offset
	bytesRead := 0
	seq := int64(0)

	// add records one assembled line: it takes the text and the number of file
	// bytes the line consumed, and advances the read cursor past them.
	add := func(text []byte, consumed int) {
		seq++
		message := sanitizeMessage(string(text))
		lines = append(lines, Line{
			Seq:     seq,
			TS:      t.clock().UTC(),
			Level:   levelOf(message),
			Message: capMessage(message, t.opts.MaxLineBytes),
			Offset:  cursor,
		})
		cursor += int64(consumed)
		bytesRead += consumed
	}

	result := func() ([]Line, error) {
		if len(lines) == 0 {
			return nil, nil
		}
		return lines, nil
	}

	for len(lines) < maxLines && bytesRead < readSinceMaxBytes {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("tailer: read log source %s: %w", src.ID, err)
		}

		frag, readErr := reader.ReadSlice('\n')
		if len(frag) > 0 {
			pending = append(pending, frag...)
			switch {
			case readErr == nil:
				add(trimTrailingCR(pending[:len(pending)-1]), len(pending))
				pending = pending[:0]
			case len(pending) > t.opts.MaxLineBytes:
				add(pending, len(pending))
				pending = pending[:0]
			}
		}

		switch {
		case readErr == nil, errors.Is(readErr, bufio.ErrBufferFull):
			continue
		case errors.Is(readErr, io.EOF):
			return result()
		default:
			return nil, fmt.Errorf("tailer: read log source %s: %w", src.ID, readErr)
		}
	}

	return result()
}

// Positions returns a copy of every persisted read position, keyed by the
// cleaned path of the file it belongs to. The copy is fresh on every call, so a
// caller cannot mutate the live store through it.
func (t *Tailer) Positions() map[string]Position {
	if t.store == nil {
		return map[string]Position{}
	}
	return t.store.snapshot()
}

// Close flushes the read positions to disk. It is the shutdown call the agent's
// main makes once, and a second call after a failed flush is harmless: the
// store stays dirty and writes again.
func (t *Tailer) Close() error {
	if t.store == nil {
		return nil
	}
	if err := t.store.close(); err != nil {
		return fmt.Errorf("tailer: close positions store: %w", err)
	}
	return nil
}

// follower is the per-source state of one Follow loop. Nothing in it is shared
// between sources: the ring, the partial line, the sequence counter and the
// backoff belong to this source alone, and the only Tailer state a follower
// reaches is the positions store and the batch gate.
type follower struct {
	src Source

	// file and reader are the descriptor being followed and the buffered reader
	// over it. Both are nil until the source first opens.
	file   *os.File
	reader *bufio.Reader

	// pos is the read position: file identity, the offset just past the last
	// complete line, the first-line fingerprint and the size at the last read.
	pos Position

	ring *ringBuffer
	seq  int64

	backoff    *reporter.Backoff
	nextShipAt time.Time
	dropped    int64

	// pending holds the bytes of the line being assembled, which begin at
	// pos.Offset: everything the reader has consumed beyond the last complete
	// line. They are never shipped on their own, so a write still in flight
	// cannot be delivered twice.
	pending []byte

	// missingLogged records that the unreadable-path warning has been written,
	// so a path that stays absent is one log record and not one per poll.
	missingLogged bool
	// deniedLogged does the same for a source the agent refuses to follow —
	// one the allowed_roots guard rejects, or one whose path is not a regular
	// file. It is cleared when the source opens (clearUnreadable), so a source
	// that recovers and is refused again reports its new transition.
	deniedLogged bool
	// authLogged does the same for a rejected agent token, which is worth one
	// loud record rather than one per batch.
	authLogged bool

	// saved is the position last handed to the store, so a poll that read
	// nothing does not re-write an unchanged record.
	saved      Position
	savedValid bool
}

// ensure fills in the collaborators a follower needs, so the poll seam works
// on a follower a test built by hand as well as on one newFollower made.
func (f *follower) ensure(t *Tailer) {
	if f.ring == nil {
		f.ring = newRingBuffer(t.opts.RingLines)
	}
	if f.backoff == nil {
		f.backoff = reporter.NewBackoffWithSource(t.clock, nil)
	}
}

// newFollower returns the state for one followed source.
func (t *Tailer) newFollower(src Source) *follower {
	return &follower{
		src:     src,
		ring:    newRingBuffer(t.opts.RingLines),
		backoff: reporter.NewBackoffWithSource(t.clock, nil),
	}
}

// release closes a follower's descriptor and persists its last position. It is
// Follow's defer, so a source that stops — removed by a config change, or the
// agent shutting down — leaves an accurate offset behind.
func (t *Tailer) release(f *follower) {
	if f.file == nil {
		return
	}
	t.persist(f)
	t.closeFile(f)
}

// poll performs one read/ship step for one source. That is its whole contract,
// and it is a method of its own so a test can drive the loop one step at a time
// with an injected clock instead of sleeping on the real one:
//
//   - reconcile makes the held descriptor match the file the path names today,
//     draining what the descriptor still holds before it looks at the path;
//   - readNew consumes every complete line the descriptor now offers and leaves
//     a partial line in pending;
//   - persist hands the moved position to the store;
//   - ship sends at most one batch, and only when the ring has lines, the
//     source's own retry delay has elapsed and the host-wide gate allows one.
//
// An error it returns is either a refusal of the source (errSourceInvalid or
// errSourceNotAllowed) or an unexpected I/O failure. Neither is fatal to the
// loop: Follow logs and polls again.
func (t *Tailer) poll(ctx context.Context, f *follower) error {
	f.ensure(t)

	if err := t.reconcile(f); err != nil {
		return err
	}
	if f.file == nil {
		// The path cannot be opened right now; reconcile logged the transition.
		return nil
	}
	if err := t.readNew(f); err != nil {
		return err
	}
	t.persist(f)
	return t.ship(ctx, f)
}

// reconcile makes the descriptor a follower holds the descriptor of the file
// the configured path names today.
//
// The order is the point. A rename-and-create rotation leaves the old inode
// readable through the descriptor already held, so the follower drains that
// descriptor to end of file *before* it looks at the path again: a line written
// just before the rename is delivered from the old file, and the new file is
// opened afterwards at offset 0. Draining first and reopening second is what
// makes a rotation lose no line and duplicate none — reopening first would
// abandon whatever the old inode still held, and looking at the path without
// draining would leave it unread for good.
func (t *Tailer) reconcile(f *follower) error {
	if f.file == nil {
		return t.openSource(f, false)
	}

	if err := t.readNew(f); err != nil {
		return err
	}

	path, err := resolveAllowedPath(f.src, f.src.Path)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		// The path is gone. Keep the descriptor and the position: a
		// rename-and-create pair completes within a poll or two, and resetting
		// the offset here would skip every line the new file gains meanwhile.
		t.noteUnreadable(f, err)
		return nil
	}
	device, inode, err := identityOf(info)
	if err != nil {
		return fmt.Errorf("tailer: identify log source %s: %w", f.src.ID, err)
	}
	if device == f.pos.Device && inode == f.pos.Inode {
		t.clearUnreadable(f)
		return nil
	}

	// The path names a different inode: the file was rotated. Whatever the old
	// descriptor still held has been read above, so a line that never got its
	// newline is flushed as the old file's last line before that file is closed.
	t.log().Info("tailer: log file rotated; following the new file", "source", f.src.ID)
	t.flushPending(f)
	t.persist(f)
	t.closeFile(f)
	return t.openSource(f, true)
}

// openSource opens the source's path read-only and adopts the position to read
// from.
//
// fresh selects "start at offset 0": it is what a rotation needs, because the
// stored position belongs to the inode that was just replaced. Otherwise the
// stored position is resumed only when the file's device and inode equal the
// stored pair and the first line still fingerprints the same. That second
// condition is the inode-reuse guard: the kernel hands a recycled inode to a
// new file, so matching identity alone would place the offset inside unrelated
// content and silently skip that content's first lines. When either check
// fails the file is read from the start with a freshly computed fingerprint.
//
// A path the allowed_roots guard refuses, or one that names something other
// than a regular file, is returned to the caller, which reports it; any other
// path that cannot be opened is logged once per transition and nil is returned,
// so the next poll tries again.
func (t *Tailer) openSource(f *follower, fresh bool) error {
	// The allowed_roots guard and the open are one step (openAllowedPath): this
	// is the only place a followed file is opened.
	file, err := openAllowedPath(f.src, f.src.Path)
	if err != nil {
		if errors.Is(err, errSourceInvalid) || errors.Is(err, errSourceNotAllowed) {
			return err
		}
		t.noteUnreadable(f, err)
		return nil
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("tailer: stat log source %s: %w", f.src.ID, err)
	}
	device, inode, err := identityOf(info)
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("tailer: identify log source %s: %w", f.src.ID, err)
	}
	fingerprint, err := fingerprintOf(file)
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("tailer: fingerprint log source %s: %w", f.src.ID, err)
	}

	start := int64(0)
	if !fresh && t.store != nil {
		stored, ok := t.store.get(f.src.Path)
		identityMatches := ok && stored.Device == device && stored.Inode == inode
		fingerprintMatches := stored.Fingerprint == "" || stored.Fingerprint == fingerprint
		// An offset past the current size means the file was truncated while the
		// agent was not running, so the stored offset cannot be trusted either.
		if identityMatches && fingerprintMatches && stored.Offset > 0 && stored.Offset <= info.Size() {
			start = stored.Offset
		}
	}
	if start > 0 {
		if _, err := file.Seek(start, io.SeekStart); err != nil {
			_ = file.Close()
			return fmt.Errorf("tailer: seek log source %s: %w", f.src.ID, err)
		}
	}

	f.file = file
	f.reader = bufio.NewReaderSize(file, readBufferBytes)
	f.pos = Position{Device: device, Inode: inode, Offset: start, Fingerprint: fingerprint, Size: info.Size()}
	f.pending = f.pending[:0]
	t.clearUnreadable(f)
	return nil
}

// readNew consumes every complete line the held descriptor offers, advancing
// the position as it goes.
//
// Two conditions can make the held descriptor disagree with what the follower
// believes about it. A file that shrank below the consumed offset was
// truncated, so reading restarts at 0 and the fingerprint is dropped, its first
// line being gone. A file that shrank into the partial line held in pending has
// lost those bytes, so the partial is discarded and reading resumes just past
// the last complete line. Both keep the same descriptor.
func (t *Tailer) readNew(f *follower) error {
	if f.file == nil {
		return nil
	}
	if f.reader == nil {
		f.reader = bufio.NewReaderSize(f.file, readBufferBytes)
	}

	info, err := f.file.Stat()
	if err != nil {
		return fmt.Errorf("tailer: stat open log source %s: %w", f.src.ID, err)
	}
	size := info.Size()
	switch {
	case size < f.pos.Offset:
		if err := t.rewind(f); err != nil {
			return err
		}
	case size < f.pos.Offset+int64(len(f.pending)):
		if err := t.seekTo(f, f.pos.Offset); err != nil {
			return err
		}
		f.pending = f.pending[:0]
	}
	f.pos.Size = size

	for {
		frag, readErr := f.reader.ReadSlice('\n')
		if len(frag) > 0 {
			t.consume(f, frag, readErr == nil)
		}
		switch {
		case readErr == nil, errors.Is(readErr, bufio.ErrBufferFull):
			continue
		case errors.Is(readErr, io.EOF):
			t.refreshFingerprint(f)
			return nil
		default:
			return fmt.Errorf("tailer: read log source %s: %w", f.src.ID, readErr)
		}
	}
}

// consume folds one fragment returned by the reader into pending and emits the
// complete line it finishes.
//
// complete reports whether the fragment ended with a newline, which is the only
// condition that lets a line be emitted: a partial line stays in pending and
// pos.Offset stays at its first byte, so bytes still being written are neither
// shipped twice nor split across two batches. A pending buffer that grows past
// MaxLineBytes without seeing a newline — a binary file, or a writer that never
// terminates a line — is emitted truncated and advanced, so memory stays
// bounded and the file keeps being followed instead of stalling on a byte that
// never arrives.
func (t *Tailer) consume(f *follower, frag []byte, complete bool) {
	f.pending = append(f.pending, frag...)
	switch {
	case complete:
		t.emit(f, string(trimTrailingCR(f.pending[:len(f.pending)-1])), int64(len(f.pending)))
		f.pending = f.pending[:0]
	case len(f.pending) > t.lineLimit():
		t.emit(f, string(f.pending), int64(len(f.pending)))
		f.pending = f.pending[:0]
	}
}

// emit records one line and advances the read position past the bytes it
// consumed. Seq is this source's per-process ordinal: it tells the control
// plane's operator which lines of a batch came from where in the read, and it
// is not a deduplication key. A line the ring had no room for is counted in
// dropped and reported with the next accepted batch, never dropped silently.
func (t *Tailer) emit(f *follower, text string, consumed int64) {
	f.seq++
	message := sanitizeMessage(text)
	line := Line{
		Seq:     f.seq,
		TS:      t.clock().UTC(),
		Level:   levelOf(message),
		Message: capMessage(message, t.lineLimit()),
		Offset:  f.pos.Offset,
	}
	f.pos.Offset += consumed
	if dropped := f.ring.push(line); dropped > 0 {
		f.dropped += int64(dropped)
	}
}

// seekTo moves the held descriptor and its reader to offset.
func (t *Tailer) seekTo(f *follower, offset int64) error {
	if _, err := f.file.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("tailer: seek log source %s: %w", f.src.ID, err)
	}
	if f.reader == nil {
		f.reader = bufio.NewReaderSize(f.file, readBufferBytes)
		return nil
	}
	f.reader.Reset(f.file)
	return nil
}

// rewind starts the held descriptor over after a truncation: the bytes before
// the old offset no longer exist, so reading restarts at 0 and the fingerprint
// is dropped, to be recomputed from whatever first line is written next.
func (t *Tailer) rewind(f *follower) error {
	if err := t.seekTo(f, 0); err != nil {
		return err
	}
	f.pos.Offset = 0
	f.pos.Size = 0
	f.pos.Fingerprint = ""
	f.pending = f.pending[:0]
	return nil
}

// refreshFingerprint recomputes the first-line fingerprint once the file has a
// first line again: after a truncation the old fingerprint described bytes that
// are gone, and an empty file has none to describe.
func (t *Tailer) refreshFingerprint(f *follower) {
	if f.pos.Fingerprint != "" {
		return
	}
	fingerprint, err := fingerprintOf(f.file)
	if err != nil {
		t.log().Debug("tailer: could not fingerprint the log source", "source", f.src.ID, "error", err)
		return
	}
	f.pos.Fingerprint = fingerprint
}

// flushPending emits the bytes of an unterminated final line as the last line
// of a file that has just been rotated away. A rotating writer has stopped
// writing to that inode, so those bytes are all the line there is, and dropping
// them would skip the line the rotation interrupted.
func (t *Tailer) flushPending(f *follower) {
	if len(f.pending) == 0 {
		return
	}
	t.emit(f, string(trimTrailingCR(f.pending)), int64(len(f.pending)))
	f.pending = f.pending[:0]
}

// closeFile closes the held descriptor, if there is one.
func (t *Tailer) closeFile(f *follower) {
	if f.file == nil {
		return
	}
	if err := f.file.Close(); err != nil {
		t.log().Debug("tailer: closing the log source failed", "source", f.src.ID, "error", err)
	}
	f.file = nil
	f.reader = nil
}

// persist hands the follower's position to the store when it has moved. The
// store rate-limits its own writes, so calling this on every poll costs a
// struct comparison and keeps the file at most a couple of seconds behind.
func (t *Tailer) persist(f *follower) {
	if t.store == nil {
		return
	}
	if f.savedValid && f.saved == f.pos {
		return
	}
	t.store.set(f.src.Path, f.pos)
	f.saved = f.pos
	f.savedValid = true
}

// lineLimit is Options.MaxLineBytes with the default applied, so a Tailer built
// without New still bounds its lines.
func (t *Tailer) lineLimit() int {
	if t.opts.MaxLineBytes > 0 {
		return t.opts.MaxLineBytes
	}
	return defaultMaxLineBytes
}

// noteUnreadable logs a path that cannot be opened or has disappeared, once per
// transition rather than once per poll. The warning carries the source id only:
// the path and the cause are a debug-level diagnostic, because agent logs are
// meant to be safe to paste.
func (t *Tailer) noteUnreadable(f *follower, err error) {
	if f.missingLogged {
		return
	}
	f.missingLogged = true
	t.log().Warn("tailer: log source is not readable; retrying", "source", f.src.ID)
	t.log().Debug("tailer: opening the log source failed", "source", f.src.ID, "error", err)
}

// clearUnreadable resets the transition state once the path is readable again,
// so a source that recovers and is refused later is a new transition to report.
func (t *Tailer) clearUnreadable(f *follower) {
	f.missingLogged = false
	f.deniedLogged = false
}

// logPollError reports a poll failure the loop is about to retry. A refusal is
// worth one loud record per transition: a source the allowed_roots guard
// rejects is a security event to read about, and a source the agent cannot
// follow — most often a path that names a directory or another non-regular
// file — is a configured source the operator expects data from and would
// otherwise never hear about. An I/O failure stays a debug diagnostic, because
// the file may simply have been rotated between two polls and the next one
// succeeds.
//
// The two refusal classes carry different error text because they name
// different causes. Only the source id goes on the error record; the error
// itself, which names the host path and its mode, stays on the debug record,
// because agent logs are meant to be safe to paste (AAP §0.14.1).
func (t *Tailer) logPollError(f *follower, err error) {
	switch {
	case errors.Is(err, errSourceNotAllowed):
		if f.deniedLogged {
			t.log().Debug("tailer: log source is still refused by the allowed_roots guard", "source", f.src.ID)
			return
		}
		f.deniedLogged = true
		t.log().Error("tailer: log source is refused by the allowed_roots guard; nothing is read from it", "source", f.src.ID)
		t.log().Debug("tailer: the allowed_roots guard rejected the log source", "source", f.src.ID, "error", err)
	case errors.Is(err, errSourceInvalid):
		if f.deniedLogged {
			t.log().Debug("tailer: log source is still not followable; nothing is read from it", "source", f.src.ID)
			return
		}
		f.deniedLogged = true
		t.log().Error("tailer: log source is not followable; nothing is read from it", "source", f.src.ID)
		t.log().Debug("tailer: the log source is invalid", "source", f.src.ID, "error", err)
	default:
		t.log().Debug("tailer: polling the log source failed; retrying", "source", f.src.ID, "error", err)
	}
}

// parseSourceID returns the integer log_sources.id the configured source id
// names. The control plane issues that id as a decimal number and the agent
// carries it in LogSource.ID as a string; a batch whose source_id is not a
// positive integer can never be attributed to a configured source (AAP §0.7.2),
// so an id that does not parse is refused where the source is validated and
// again where the batch is encoded.
func parseSourceID(id string) (int64, error) {
	if id == "" || strings.IndexFunc(id, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, fmt.Errorf("%w: log source id %q is not a positive decimal integer", errSourceInvalid, id)
	}
	sourceID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || sourceID <= 0 {
		return 0, fmt.Errorf("%w: log source id %q is not a positive decimal integer", errSourceInvalid, id)
	}
	return sourceID, nil
}

// validateSource reports whether a source can be followed at all, and returns
// the sentinel-classed error when it cannot: no id, an id that is not a positive
// decimal integer, no path, a relative path, a ".." element, or a path outside
// the source's allowed_roots.
func validateSource(src Source) error {
	if src.ID == "" {
		return fmt.Errorf("%w: log source id must not be empty", errSourceInvalid)
	}
	if _, err := parseSourceID(src.ID); err != nil {
		return err
	}
	if src.Path == "" {
		return fmt.Errorf("%w: log source %q has no path", errSourceInvalid, src.ID)
	}
	if !filepath.IsAbs(src.Path) {
		return fmt.Errorf("%w: log source %q path %q must be an absolute path", errSourceInvalid, src.ID, src.Path)
	}
	return allowedPath(src, src.Path)
}

// ship sends at most one batch of a source's oldest lines.
//
// It sends only when three things hold: the ring has lines, the source's own
// retry delay has elapsed, and the host-wide gate allows a batch. The gate is
// shared by every source because the control plane's allowance is 60 batches a
// minute per host (AAP §0.7.3): a per-source limit would let five sources send
// five times as much.
//
// Outcomes follow the plan's retry rules. A 2xx accepts the batch: the lines
// leave the ring, the dropped count has been reported once and is cleared, and
// the backoff resets. A transport error, a 429 or a 5xx means "not now" — the
// lines go back to the ring in their original order and the source waits for
// the shared exponential backoff. A transport failure carries its cause into the
// record, bounded, because a refused dial, a TLS failure and a DNS failure are
// three different things to fix. A 401 or 403 is treated the same way with one
// loud record per transition, because a refused token is a configuration fact
// and not a reason to stop the agent. Any other 4xx is a permanent rejection:
// that batch is dropped so a payload this version builds wrongly cannot wedge
// the source forever, and it is never retried, because a request the control
// plane refused will be refused again (AAP §0.14.1). The dropped count survives
// that path: those lines really were dropped, and the next accepted batch
// should say so.
//
// Putting a batch back is not always possible: the ring is bounded (AAP §0.4.2),
// so a source that kept reading while the request was in flight may have filled
// it, and the lines that no longer fit are evicted from the oldest end. Every
// path that prepends adds the count prepend reports to the source's dropped
// total, which is what keeps the next accepted batch's dropped field an honest
// statement of the loss instead of an under-report.
func (t *Tailer) ship(ctx context.Context, f *follower) error {
	if f.ring.len() == 0 || ctx.Err() != nil {
		return nil
	}
	now := t.clock()
	if now.Before(f.nextShipAt) {
		return nil
	}
	if !t.gate.allow(now) {
		return nil
	}

	batch := f.ring.drain(t.opts.MaxBatchLines)
	if len(batch) == 0 {
		return nil
	}

	body, err := t.encodeBatch(f, batch)
	if err != nil {
		f.dropped += int64(f.ring.prepend(batch))
		return err
	}

	start := now
	status, postErr := t.post(ctx, body)
	elapsed := t.clock().Sub(start)

	switch {
	case postErr == nil && status >= 200 && status < 300:
		f.dropped = 0
		f.authLogged = false
		f.backoff.Reset()
		f.nextShipAt = t.clock().Add(t.opts.BatchInterval)
		t.log().Debug("tailer: shipped log batch",
			"source", f.src.ID, "lines", len(batch), "status", status, "duration", elapsed)
		return nil

	case postErr != nil:
		f.dropped += int64(f.ring.prepend(batch))
		delay := f.backoff.Next()
		f.nextShipAt = t.clock().Add(delay)
		t.log().Warn("tailer: log batch was not delivered; retrying",
			"source", f.src.ID, "lines", len(batch), "attempt", f.backoff.Attempts(), "retry_in", delay,
			"error", t.errText(postErr))
		return nil

	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		f.dropped += int64(f.ring.prepend(batch))
		delay := f.backoff.Next()
		f.nextShipAt = t.clock().Add(delay)
		if f.authLogged {
			t.log().Debug("tailer: log batch still refused as unauthorized",
				"source", f.src.ID, "status", status, "attempt", f.backoff.Attempts())
			return nil
		}
		f.authLogged = true
		t.log().Error("tailer: the control plane refused this host's agent credentials; log batches are not being accepted",
			"source", f.src.ID, "status", status, "attempt", f.backoff.Attempts())
		return nil

	case status == http.StatusTooManyRequests || status >= 500:
		f.dropped += int64(f.ring.prepend(batch))
		delay := f.backoff.Next()
		f.nextShipAt = t.clock().Add(delay)
		t.log().Warn("tailer: control plane could not accept the log batch; retrying",
			"source", f.src.ID, "lines", len(batch), "status", status,
			"attempt", f.backoff.Attempts(), "retry_in", delay)
		return nil

	case status >= 400:
		f.backoff.Reset()
		t.log().Warn("tailer: control plane rejected the log batch; dropping it",
			"source", f.src.ID, "lines", len(batch), "status", status)
		return nil

	default:
		f.dropped += int64(f.ring.prepend(batch))
		delay := f.backoff.Next()
		f.nextShipAt = t.clock().Add(delay)
		t.log().Warn("tailer: unexpected response for the log batch; retrying",
			"source", f.src.ID, "lines", len(batch), "status", status, "attempt", f.backoff.Attempts())
		return nil
	}
}

// logBatch is the body POST /api/v1/agent/logs accepts: the plan's snake_case
// contract (AAP §0.7.3). SourceID is the integer log_sources.id the control
// plane attributes the batch to: AgentLogBatch.source_id is an int and
// log_entries.source_id a BIGINT against log_sources.id (AAP §0.7.2), while the
// agent's configuration carries that same id as the decimal string
// LogSource.ID. Dropped carries the lines the ring had no room for since the
// last accepted batch.
type logBatch struct {
	SchemaVersion int       `json:"schema_version"`
	HostID        string    `json:"host_id"`
	SourceID      int64     `json:"source_id"`
	SentAt        time.Time `json:"sent_at"`
	Dropped       int64     `json:"dropped"`
	Lines         []Line    `json:"lines"`
}

// encodeBatch renders one batch as JSON.
func (t *Tailer) encodeBatch(f *follower, lines []Line) ([]byte, error) {
	sourceID, err := parseSourceID(f.src.ID)
	if err != nil {
		return nil, fmt.Errorf("tailer: encode log batch for source %s: %w", f.src.ID, err)
	}
	payload := logBatch{
		SchemaVersion: logSchemaVersion,
		HostID:        t.opts.HostID,
		SourceID:      sourceID,
		SentAt:        t.clock().UTC(),
		Dropped:       f.dropped,
		Lines:         lines,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("tailer: encode log batch for source %s: %w", f.src.ID, err)
	}
	return body, nil
}

// post performs one delivery attempt and returns the response's status code.
//
// The body is always drained and closed, so the connection can go back to the
// pool. Only errorBodyPreviewBytes of a failing response is read at all, and it
// is decoded for the control plane's error envelope rather than logged: the
// debug record carries the status and the envelope's code and bounded message
// only. A validation error can echo fragments of the lines the agent just
// submitted, and the agent's own log has to stay safe to paste (AAP §0.14.1),
// so details and the raw body are never logged. The agent token travels in the
// Authorization header and is never logged or formatted into an error; a
// control-plane message or a proxy's error page that echoed the header is
// scrubbed of it through reporter.RedactToken before the envelope's code and
// message are bounded and logged, so the credential cannot reach the record
// even then.
func (t *Tailer) post(ctx context.Context, body []byte) (int, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, shipTimeout)
	defer cancel()

	client := t.client
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, t.logsURL, strings.NewReader(string(body)))
	if err != nil {
		return 0, fmt.Errorf("tailer: build log batch request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+t.opts.Token)
	req.Header.Set("X-Fleetview-Host-Id", t.opts.HostID)

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	preview, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyPreviewBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		attrs := []any{"status", resp.StatusCode}
		if code, message, ok := parseErrorEnvelope(preview); ok {
			attrs = append(attrs,
				"code", capMessage(t.redact(code), errorCodeBytes),
				"message", capMessage(t.redact(message), errorMessageBytes))
		}
		t.log().Debug("tailer: log ingest response", attrs...)
	}
	return resp.StatusCode, nil
}

// errorEnvelope is the control plane's uniform error shape (AAP §0.7.3):
// {"error": {"code": "...", "message": "...", "details": {...}}}. Only code and
// message are kept: details can echo the batch the agent submitted, so nothing
// of it is retained or logged.
type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// parseErrorEnvelope decodes the uniform error envelope out of the bounded
// preview of a failing response, reporting whether the body was that envelope at
// all. A proxy's HTML error page, an empty body or a body whose envelope was cut
// short by the preview reports false, and the caller logs the status alone
// rather than anything the body happened to say.
func parseErrorEnvelope(preview []byte) (code, message string, ok bool) {
	var envelope errorEnvelope
	if err := json.Unmarshal(preview, &envelope); err != nil {
		return "", "", false
	}
	if envelope.Error.Code == "" && envelope.Error.Message == "" {
		return "", "", false
	}
	return envelope.Error.Code, envelope.Error.Message, true
}

// batchGate spaces shipped batches across every source on this host. The control
// plane allows 60 log batches a minute per host (AAP §0.7.3), so the limit
// belongs to the agent rather than to one source.
type batchGate struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
	armed    bool
}

// allow reports whether a batch may ship now, and reserves the slot when it may.
// The clock is the tailer's, so a test driving an injected clock decides every
// decision the gate makes.
func (g *batchGate) allow(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.interval <= 0 {
		return true
	}
	if g.armed && now.Before(g.next) {
		return false
	}
	g.next = now.Add(g.interval)
	g.armed = true
	return true
}

// ringBuffer holds the lines a source has read and not yet shipped, oldest
// first, in a fixed capacity. Overflow drops the oldest line and reports the
// drop, so a source that outruns its delivery budget is visibly behind instead
// of quietly truncated in the middle.
type ringBuffer struct {
	buf  []Line
	head int
	size int
}

// newRingBuffer returns a ring holding at most capacity lines. A non-positive
// capacity becomes one, so the ring is always usable and never allocates
// without bound.
func newRingBuffer(capacity int) *ringBuffer {
	if capacity < 1 {
		capacity = 1
	}
	return &ringBuffer{buf: make([]Line, capacity)}
}

// len reports how many lines are waiting.
func (r *ringBuffer) len() int {
	return r.size
}

// push appends a line at the newest end and returns the number of lines this
// call dropped (0 or 1): with the ring full, the oldest line is the one that
// goes.
func (r *ringBuffer) push(line Line) int {
	dropped := 0
	if r.size == len(r.buf) {
		r.head = (r.head + 1) % len(r.buf)
		r.size--
		dropped = 1
	}
	r.buf[(r.head+r.size)%len(r.buf)] = line
	r.size++
	return dropped
}

// drain removes and returns up to max of the oldest lines, oldest first. A
// non-positive max drains the ring.
func (r *ringBuffer) drain(max int) []Line {
	if r.size == 0 {
		return nil
	}
	n := r.size
	if max > 0 && max < n {
		n = max
	}
	out := make([]Line, 0, n)
	for i := 0; i < n; i++ {
		index := (r.head + i) % len(r.buf)
		out = append(out, r.buf[index])
		// Clearing the slot releases the line's text to the garbage collector.
		r.buf[index] = Line{}
	}
	r.head = (r.head + n) % len(r.buf)
	r.size -= n
	return out
}

// prepend puts drained lines back at the oldest end in their original order, so
// a batch that could not be delivered leaves the ring as it was. It returns how
// many lines had no room: the oldest ones, since the ring holds newer lines by
// then. Those lines are evicted, so a caller that discards the count loses the
// drop from its accounting — the ring holds 1,000 lines per source (AAP §0.4.2)
// and the dropped total is how an operator learns the source outran the
// delivery budget.
func (r *ringBuffer) prepend(lines []Line) int {
	dropped := 0
	for i := len(lines) - 1; i >= 0; i-- {
		if r.size == len(r.buf) {
			dropped++
			continue
		}
		r.head = (r.head - 1 + len(r.buf)) % len(r.buf)
		r.buf[r.head] = lines[i]
		r.size++
	}
	return dropped
}

// allowedPath reports whether path may be opened for src. It is the guard both
// Follow and ReadSince run before every open of a configured path.
func allowedPath(src Source, path string) error {
	_, err := resolveAllowedPath(src, path)
	return err
}

// resolveAllowedPath proves that path lies inside one of src's allowed_roots and
// returns the path to open.
//
// The check is lexical first and then real. The candidate is cleaned, required
// to be absolute and free of ".." elements, and proven to sit inside a root
// with filepath.Rel — never with a string prefix, which would let
// /var/log/fleetview-evil pass for /var/log/fleetview. When the path exists its
// symlinks are resolved and the resolved path is checked again, so a symlink
// planted after the configuration was validated cannot widen the source; a root
// that is itself a symlink is resolved the same way, so a legitimate root still
// matches the path it names.
//
// Running this on every open rather than once at startup duplicates what
// config.Validate already enforced, and the duplication is deliberate: sources
// arrive by a config.sync push from the control plane, and this is the agent's
// own last guard against a compromised control plane turning it into a reader
// for files the host administrator never allowed (AAP §0.4.3).
func resolveAllowedPath(src Source, path string) (string, error) {
	lexical, err := containedPath(path, src.AllowedRoots)
	if err != nil {
		return "", err
	}

	roots := resolvedRoots(src.AllowedRoots)
	resolved, err := filepath.EvalSymlinks(lexical)
	switch {
	case err == nil:
		if _, err := containedPath(resolved, roots); err != nil {
			return "", fmt.Errorf("%w: log path %q resolves to %q, which is outside its allowed_roots",
				errSourceNotAllowed, path, resolved)
		}
		return resolved, nil

	case errors.Is(err, os.ErrNotExist):
		// The file does not exist yet — a source created later, or one being
		// rotated in. Resolve the directory holding it, so a symlinked parent is
		// still followed, and check the path the open would name.
		dir, dirErr := filepath.EvalSymlinks(filepath.Dir(lexical))
		if dirErr != nil {
			if errors.Is(dirErr, os.ErrNotExist) {
				// Nothing on disk yet: the lexical result stands and the open
				// fails with ENOENT for the caller to log and retry.
				return lexical, nil
			}
			return "", fmt.Errorf("%w: log path %q cannot be resolved: %w", errSourceNotAllowed, path, dirErr)
		}
		candidate := filepath.Join(dir, filepath.Base(lexical))
		if _, err := containedPath(candidate, roots); err != nil {
			return "", fmt.Errorf("%w: log path %q resolves to %q, which is outside its allowed_roots",
				errSourceNotAllowed, path, candidate)
		}
		return candidate, nil

	default:
		return "", fmt.Errorf("%w: log path %q cannot be resolved: %w", errSourceNotAllowed, path, err)
	}
}

// openAllowedPath proves that path lies inside src's allowed_roots and opens
// the file the guard accepted. It is the only way this package opens a
// configured source: Follow's openSource and ReadSince both go through it, so
// no code path reads a path the guard has not accepted (AAP §0.4.3).
//
// The guard alone is not enough to open by name, because validating a path and
// then opening it are two separate path walks: a symlink planted between them
// would be followed by the open. openResolvedPath closes that window on the
// path the guard returned, and both steps stay separate functions so a test can
// resolve a path, change the filesystem, and then drive the open itself.
func openAllowedPath(src Source, path string) (*os.File, error) {
	resolved, err := resolveAllowedPath(src, path)
	if err != nil {
		return nil, err
	}
	return openResolvedPath(resolved)
}

// openResolvedPath opens resolved — a path resolveAllowedPath has already
// accepted — and proves the descriptor it returns names that file and that the
// file is one a tailer can read.
//
// O_NOFOLLOW refuses a symlink planted at the last component in the window
// between the guard and the open: the kernel answers that open with ELOOP and
// no descriptor is ever returned. An intermediate directory swapped for a
// symlink is not covered by O_NOFOLLOW, because the last component is still a
// regular file, so the descriptor's own path is read back from /proc/self/fd:
// that readlink is the kernel's dentry path for the file the descriptor really
// holds, with every symlink resolved, so a path walked through a replaced
// directory reads back as the directory it actually reached. A mismatch closes
// the descriptor and is refused with errSourceNotAllowed, the class of a guard
// refusal, so the open never hands out a file the guard did not accept. Reading
// the path back through /proc/self/fd is sound because the agent targets Linux
// only (AAP §0.9.2).
//
// The descriptor's type is then checked with fstat, because the guard proves
// where a path lands and says nothing about what sits there, and Linux opens a
// directory read-only without complaint: without this check the follower would
// open a directory, the first-line fingerprint read would fail with EISDIR on
// every poll, and the source would ship nothing with no visible error (a log
// the operator configured and never hears from). A directory, FIFO, socket or
// device is closed and refused with errSourceInvalid, the class of a source the
// agent will not follow, so neither a live follow nor a backfill reads it.
//
// O_NONBLOCK is what keeps that check from blocking: a FIFO opened read-only
// waits in the open until a writer appears, which would hold the follower's
// poll loop for good, whereas with O_NONBLOCK the open answers at once, fstat
// reports the FIFO's mode and the refusal follows. O_NONBLOCK has no effect on
// a regular file's reads, so the descriptor handed on for a file that passes
// the check reads exactly as an ordinary read-only descriptor does.
//
// A refused final-component symlink is not a property of the source: the ELOOP
// is a non-sentinel open failure the caller treats as transient, and the next
// poll resolves the path again and refuses it through the guard when the link
// points outside the allowed roots. A unix socket is the one non-regular path
// that never yields a descriptor to check — the kernel answers open with ENXIO
// — so the path's own stat is what still refuses it, in the same class and with
// the same message as a directory or a FIFO, rather than leaving it looking
// like a transient open failure.
func openResolvedPath(resolved string) (*os.File, error) {
	file, err := os.OpenFile(resolved, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if info, statErr := os.Stat(resolved); statErr == nil && !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: log path %q is not a regular file (mode %s)", errSourceInvalid, resolved, info.Mode())
		}
		// os.OpenFile's error already names the path it could not open, so the
		// wrap adds only what step failed.
		return nil, fmt.Errorf("tailer: open the allowed log path: %w", err)
	}

	opened, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", file.Fd()))
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("tailer: read the opened path of %q: %w", resolved, err)
	}
	if opened != resolved {
		_ = file.Close()
		return nil, fmt.Errorf("%w: log path %q opened as %q", errSourceNotAllowed, resolved, opened)
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("tailer: stat the opened log path %q: %w", resolved, err)
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("%w: log path %q is not a regular file (mode %s)", errSourceInvalid, resolved, info.Mode())
	}
	return file, nil
}

// containedPath cleans candidate and proves it lies inside one of roots,
// returning the cleaned path a caller opens.
func containedPath(candidate string, roots []string) (string, error) {
	cleaned := filepath.Clean(candidate)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("%w: log path %q must be an absolute path", errSourceInvalid, candidate)
	}
	if hasDotDotElement(cleaned) {
		return "", fmt.Errorf("%w: log path %q must not contain a %q element", errSourceInvalid, candidate, "..")
	}
	if len(roots) == 0 {
		return "", fmt.Errorf("%w: log path %q has no allowed_roots to check it against", errSourceNotAllowed, candidate)
	}
	for i, root := range roots {
		cleanRoot := filepath.Clean(root)
		if !filepath.IsAbs(cleanRoot) {
			return "", fmt.Errorf("%w: allowed_roots[%d] %q must be an absolute path", errSourceInvalid, i, root)
		}
		if hasDotDotElement(cleanRoot) {
			return "", fmt.Errorf("%w: allowed_roots[%d] %q must not contain a %q element", errSourceInvalid, i, root, "..")
		}
		if withinRoot(cleanRoot, cleaned) {
			return cleaned, nil
		}
	}
	return "", fmt.Errorf("%w: log path %q is outside its allowed_roots %v", errSourceNotAllowed, candidate, roots)
}

// resolvedRoots returns the roots with their symlinks resolved, so a root that
// is itself a symlink matches the resolved path it names. A root that cannot be
// resolved is kept as it is: the lexical check has already accepted it.
func resolvedRoots(roots []string) []string {
	out := make([]string, 0, len(roots))
	for _, root := range roots {
		cleanRoot := filepath.Clean(root)
		if resolved, err := filepath.EvalSymlinks(cleanRoot); err == nil {
			cleanRoot = resolved
		}
		out = append(out, cleanRoot)
	}
	return out
}

// withinRoot reports whether path is root itself or lies below it, proved with
// filepath.Rel: the relative result is refused when it is "..", starts with
// "../" or is absolute.
func withinRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}

// hasDotDotElement reports whether the cleaned path still names a parent
// directory. Cleaning removes every ".." from an absolute path, so this catches
// the relative forms that survive cleaning.
func hasDotDotElement(path string) bool {
	for _, element := range strings.Split(path, string(filepath.Separator)) {
		if element == ".." {
			return true
		}
	}
	return false
}

// identityOf returns the device and inode a file's stat carries. The type
// assertion is checked rather than assumed: stat data of another shape yields
// an error, never a panic, because a monitoring agent has to keep running.
func identityOf(info os.FileInfo) (device, inode uint64, err error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return 0, 0, fmt.Errorf("unexpected stat type %T: file identity is unavailable", info.Sys())
	}
	return uint64(stat.Dev), uint64(stat.Ino), nil
}

// fingerprintOf hashes the file's first line: at most fingerprintProbeBytes
// read from offset 0 up to the first newline, hashed with SHA-256 and kept to
// fingerprintHexLength hex characters. An empty file has an empty fingerprint,
// which the resume rule treats as matching anything until a first line exists.
//
// The read is a ReadAt, so it disturbs neither the descriptor's own offset nor
// the buffered reader over it.
func fingerprintOf(file *os.File) (string, error) {
	probe := make([]byte, fingerprintProbeBytes)
	n, err := file.ReadAt(probe, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	probe = probe[:n]
	for i, b := range probe {
		if b == '\n' {
			probe = probe[:i]
			break
		}
	}
	if len(probe) == 0 {
		return "", nil
	}
	sum := sha256.Sum256(probe)
	return hex.EncodeToString(sum[:])[:fingerprintHexLength], nil
}

// levelOf takes the level out of a line's text with the package's one
// heuristic: the first recognised level token within levelScanBytes of the
// start, normalised into the fixed set. Nothing else is parsed — no timestamp
// extraction and no structured decoding, which the plan leaves to the backend —
// and an unrecognised or absent token reads as info.
func levelOf(text string) string {
	prefix := text
	if len(prefix) > levelScanBytes {
		prefix = prefix[:levelScanBytes]
	}
	match := levelPattern.FindStringSubmatch(prefix)
	if match == nil {
		return levelInfo
	}
	if level, ok := levelNames[strings.ToUpper(match[1])]; ok {
		return level
	}
	return levelInfo
}

// errText renders an error for a log attribute: one line of its text, scrubbed
// of the agent token and bounded to errorCauseBytes. Whitespace runs are
// collapsed so a wrapped error that carries newlines cannot split one record
// into several. The text is outbound-derived — a proxy or a transport that
// echoed the Authorization header can repeat the credential in it — so it is
// scrubbed through reporter.RedactToken before the bound, the way the reporter
// renders its own outbound-derived text: a bound applied first would cut the
// token mid-value and leave a prefix that no longer matches the whole-token
// scrub. It is what makes a transport failure's cause safe to paste (AAP
// §0.14.1).
func (t *Tailer) errText(err error) string {
	if err == nil {
		return ""
	}
	return capMessage(t.redact(strings.Join(strings.Fields(err.Error()), " ")), errorCauseBytes)
}

// capMessage applies a bound to text — a log line's message or a diagnostic
// attribute — appending the truncation marker when it has to cut, so anything
// truncated is visibly truncated rather than silently shorter than what it came
// from. The cut backs up to a rune start, so a capped message never ends in a
// split multi-byte character and stays valid UTF-8 within the cap.
func capMessage(text string, maxBytes int) string {
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + truncationMarker
}

// sanitizeMessage makes a line's text safe to ship as the control plane's
// message. A line is stored as the file carries it, so only the bytes the
// control plane refuses in a shipped line become the Unicode replacement
// character U+FFFD: a NUL byte (0x00), a DEL byte (0x7f) and each byte that is
// not valid UTF-8, which includes each byte of a CESU-8 encoded surrogate. A
// tab, an interior carriage return, a BEL or an ANSI escape is ordinary log
// content and is copied verbatim, as is a genuine U+FFFD.
//
// The control plane refuses a NUL, a DEL and an unpaired surrogate in a
// shipped line's message (its AgentLogLine schema), and a line that carries one
// is answered with a 422; a control plane that refuses a batch is not retried:
// ship drops it, so one such line would cost every line it was packed with.
// Replacing the offending bytes rather than dropping them keeps the rest of the
// line readable and the batch whole, leaves the level heuristic working (U+FFFD
// is not a word character, so a level token still matches across it), and
// leaves the read position, which counts raw file bytes, untouched. Plain UTF-8
// text with no NUL and no DEL — almost every line — is returned as it is, with
// no allocation on the common path.
func sanitizeMessage(text string) string {
	if utf8.ValidString(text) && !hasRefusedByte(text) {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	for i := 0; i < len(text); {
		if c := text[i]; c == 0x00 || c == 0x7f {
			// A NUL or a DEL byte becomes one U+FFFD: both are ASCII, so no
			// continuation byte of a multi-byte rune can fall in this range.
			b.WriteRune(utf8.RuneError)
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		if r == utf8.RuneError && size == 1 {
			// One invalid byte, including each byte of a CESU-8 encoded
			// surrogate (ED A0 80 and its like), becomes one U+FFFD; a
			// genuine U+FFFD decodes with size 3 and is copied verbatim.
			b.WriteRune(utf8.RuneError)
			i++
			continue
		}
		b.WriteString(text[i : i+size])
		i += size
	}
	return b.String()
}

// hasRefusedByte reports whether text carries a NUL byte or a DEL byte — the two
// ASCII characters the control plane refuses in a log line's message, and the
// only valid UTF-8 characters the replacement rule stops at. It is the fast
// path's test, so a line of plain text, a tab or an ANSI escape included, is
// shipped without an allocation.
func hasRefusedByte(text string) bool {
	for i := 0; i < len(text); i++ {
		if c := text[i]; c == 0x00 || c == 0x7f {
			return true
		}
	}
	return false
}

// trimTrailingCR drops the carriage return a CRLF line ends with, leaving the
// rest of the line untouched.
func trimTrailingCR(text []byte) []byte {
	if n := len(text); n > 0 && text[n-1] == '\r' {
		return text[:n-1]
	}
	return text
}
