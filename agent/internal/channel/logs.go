// Log backfill: the agent's bounded, read-only answer to a logs.read request
// (plan 0.4.3, 0.7.1 ReadSince, feature 6).
//
// Live following lives in internal/tailer, which owns rotation detection, line
// reassembly and the persisted read positions. This file is the other half of
// log access: an operator-initiated backfill that returns one fixed window of
// an already-configured file, so the dashboard can show history the follower's
// buffer no longer holds. Everything here follows from one rule — the control
// plane must never be able to turn the agent into a file reader for paths the
// host administrator did not configure:
//
//   - The request names a source_id and nothing else. The path, the allowed
//     roots and the identity of the file all come from the agent's own
//     configuration (plan 0.4.2 log_sources[]), never from the payload.
//   - The path is re-checked against its allowed_roots on every read. Sources
//     arrive by a config.sync push from the control plane, so a check that ran
//     only at startup is one push away from being bypassed; a refusal is
//     CodePathNotAllowed and no file is opened.
//   - The window is bounded twice over — MaxBackfillLines lines or
//     MaxBackfillBytes of text, whichever is reached first — and the same
//     bounds are handed to the reader so it does not read further than the
//     window needs.
//   - The handler is read-only in the strictest sense: it opens nothing, writes
//     nothing, never truncates, keeps no rotation bookkeeping and never moves
//     the follower's position, because the live follower alone owns those.
//   - Every delivered line is numbered from 1 within the call, which is the
//     seq the router puts on its stream.data frames, so a gap in the numbers
//     the control plane sees means a frame was lost.
//
// The audit row for a backfill read belongs to the control plane (host_actions,
// plan 0.4.3): the agent answers the request and records nothing but counts.
package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

// ---------------------------------------------------------------------------
// Window bounds and error codes
// ---------------------------------------------------------------------------

const (
	// MaxBackfillLines is the most lines one logs.read may deliver: one
	// operator screen of scrollback with the search context around it. It is
	// also what keeps a backfill from becoming a memory and frame-budget
	// problem on a host whose log file is gigabytes long — 2,000 lines is a few
	// hundred kilobytes held for the length of one request, and it bounds the
	// count of stream.data frames a single request can produce.
	MaxBackfillLines = 2000

	// MaxBackfillBytes is the most line text one logs.read may deliver, 1 MiB.
	// A single stream.data burst of that size lands inside a second at loopback,
	// while the socket and the dashboard's renderer stay bounded by the window
	// rather than by the size of the file being read. It is a ceiling, not a
	// target: a reader that stops earlier — the tailer's own read applies a
	// 256 KiB limit — returns a shorter window, and that is not an error.
	MaxBackfillBytes = 1 << 20
)

// Stable channel error codes for a failed logs.read. They sit beside the Code*
// set in frames.go, which names this file as the owner of these two, and a
// code keeps its value across releases because the control plane maps it to a
// stream.error frame the dashboard displays. A failure with no code of its own
// is reported as CodeInternal, and a cancelled request as CodeCancelled.
const (
	// CodeUnknownSource marks a logs.read whose source_id is not one of the log
	// sources configured on this host. It is the ordinary answer for a source
	// that was removed while a dashboard tab was still open, and it is refused
	// before any file is touched.
	CodeUnknownSource = "unknown_source"

	// CodePathNotAllowed marks a configured source whose path does not lie
	// inside its allowed_roots: a stored source whose path was tampered with, a
	// config.sync push that reached the agent without passing validation, or a
	// root list that no longer covers the path. The read is refused and nothing
	// is opened.
	CodePathNotAllowed = "path_not_allowed"
)

// Sentinel errors for the refusals this handler makes. Each is wrapped by a
// LogReadError carrying the channel code the router answers the stream with, so
// a caller can assert the class of failure with errors.Is or the wire code with
// LogReadCode.
var (
	// ErrLogSourceUnknown is wrapped when the request names a source_id that is
	// not in the configured set.
	ErrLogSourceUnknown = errors.New("channel: log source is not configured")

	// ErrLogPathNotAllowed is wrapped when a configured source's path fails the
	// allowed_roots check at read time.
	ErrLogPathNotAllowed = errors.New("channel: log path is outside its allowed_roots")

	// ErrNoBackfillReader is wrapped when a LogBackfill, or the adapter over a
	// tailer, has no reader to ask.
	ErrNoBackfillReader = errors.New("channel: no backfill reader configured")
)

// LogReadError is a logs.read failure carrying the stable channel error code
// the router answers the stream with. Message is the handler-side explanation
// and stays on the host (see FrameError): only Code travels.
type LogReadError struct {
	// Code is one of the Code* constants, never a free-form message.
	Code string
	// Message explains the failure for the agent's own log line.
	Message string
	// Err is the cause, wrapped so errors.Is and errors.As reach it.
	Err error
}

// Error renders the code, the explanation and the cause in one line, so a code
// is always visible in the text as well as in the struct.
func (e *LogReadError) Error() string {
	switch {
	case e.Message == "" && e.Err == nil:
		return "logs.read error: " + e.Code
	case e.Err == nil:
		return fmt.Sprintf("logs.read error %s: %s", e.Code, e.Message)
	case e.Message == "":
		return fmt.Sprintf("logs.read error %s: %v", e.Code, e.Err)
	default:
		return fmt.Sprintf("logs.read error %s: %s: %v", e.Code, e.Message, e.Err)
	}
}

// Unwrap exposes the cause so errors.Is(err, ErrLogPathNotAllowed) holds for a
// refusal and errors.Is(err, context.Canceled) holds for a cancelled request.
func (e *LogReadError) Unwrap() error { return e.Err }

// LogReadCode reports the channel error code a logs.read failure carries. The
// router uses it to build the stream.error frame: a failure with no code of its
// own is answered with CodeInternal, which is why the boolean matters.
func LogReadCode(err error) (string, bool) {
	var logErr *LogReadError
	if errors.As(err, &logErr) && logErr.Code != "" {
		return logErr.Code, true
	}
	return "", false
}

// ---------------------------------------------------------------------------
// Reader seam
// ---------------------------------------------------------------------------

// BackfillReader is the one thing LogBackfill needs from the log follower: the
// bounded, read-only window a logs.read request asks for. It is declared here
// rather than taken from the tailer's own signature so that this handler can be
// tested against a fake reader with no filesystem at all, and so that a change
// to the sibling's signature costs a one-line adapter in this file rather than
// a rewrite of the handler. *tailer.Tailer satisfies it through
// TailerBackfillReader below.
//
// ReadSince returns at most maxLines complete lines starting at byte offset in
// source's file and should stop at maxBytes of line text. Both bounds are
// instructions a reader honours to avoid reading past the window; LogBackfill
// re-applies the same two bounds to whatever comes back, so a reader that
// overshoots cannot make the handler deliver more than its window. offset is a
// byte position in the file, never a line count.
type BackfillReader interface {
	ReadSince(ctx context.Context, source config.LogSource, offset int64, maxLines int, maxBytes int64) ([]tailer.Line, error)
}

// TailerBackfillReader adapts *tailer.Tailer to BackfillReader.
//
// The tailer's ReadSince takes only a line bound: it applies its own fixed
// 256 KiB ceiling to the bytes it reads and numbers each Line's Seq as the
// 1-based ordinal of the returned window. This adapter is what turns that
// signature into the one the interface declares, and it is deliberately a
// one-line forward — the byte ceiling ReadSince already applies is tighter than
// MaxBackfillBytes, and LogBackfill.Read applies the byte bound to the lines it
// is handed, so forwarding maxLines is everything the handler needs.
type TailerBackfillReader struct {
	// Tailer is the follower whose ReadSince answers the request. It is used
	// read-only: the adapter never calls Follow, Close or Positions.
	Tailer *tailer.Tailer
}

// NewTailerBackfillReader returns the BackfillReader that hands logs.read
// requests to t. A nil tailer yields a reader whose every call fails with
// ErrNoBackfillReader instead of a handler that panics on first use.
func NewTailerBackfillReader(t *tailer.Tailer) TailerBackfillReader {
	return TailerBackfillReader{Tailer: t}
}

// ReadSince forwards the request to the tailer's ReadSince with the line bound
// it understands. maxBytes is not passed on: the tailer reads at most 256 KiB
// per call, which is below MaxBackfillBytes, and LogBackfill.Read applies the
// request's byte bound to the lines returned.
func (r TailerBackfillReader) ReadSince(ctx context.Context, source config.LogSource, offset int64, maxLines int, maxBytes int64) ([]tailer.Line, error) {
	if r.Tailer == nil {
		return nil, fmt.Errorf("channel: logs.read for source %s: %w", source.ID, ErrNoBackfillReader)
	}
	return r.Tailer.ReadSince(ctx, source, offset, maxLines)
}

// ---------------------------------------------------------------------------
// Request and window
// ---------------------------------------------------------------------------

// BackfillRequest is the payload of a logs.read request as the router decodes
// it. Every field except SourceID is optional, and every bound is clamped
// rather than refused: a request for a wider window than the agent allows is
// answered with the widest window the agent allows, which is what a dashboard
// "load more" control needs when it asks for the default.
type BackfillRequest struct {
	// SourceID names one of the host's configured log sources. It is the only
	// way a request names a file: no path, root or file name travels in the
	// payload.
	SourceID string `json:"source_id"`

	// MaxLines bounds the window in lines. Zero or negative means the handler's
	// own ceiling, MaxBackfillLines; a larger value is clamped to it.
	MaxLines int `json:"max_lines,omitempty"`

	// MaxBytes bounds the window in bytes of line text. Zero or negative means
	// MaxBackfillBytes; a larger value is clamped to it.
	MaxBytes int64 `json:"max_bytes,omitempty"`

	// FromOffset is the byte position in the file the window starts at. Zero
	// reads from the beginning of the file; a negative value is treated as 0,
	// because a caller that sent one meant the start rather than a failure.
	FromOffset int64 `json:"from_offset,omitempty"`

	// LimitLines is the caller's page size when the dashboard pages through a
	// window. Zero or negative leaves MaxLines to bound the window; a larger
	// value is clamped to MaxBackfillLines. With both set, the smaller of the
	// two bounds the window, so neither field can widen the other.
	LimitLines int `json:"limit_lines,omitempty"`
}

// window resolves the request's bounds into the effective line limit, byte
// limit and offset. Each limit defaults to its ceiling, is clamped to that
// ceiling, and the line limit is the smaller of MaxLines and LimitLines.
// Nothing here is an error: a request asking for more than the agent allows is
// answered with the agent's own bounds.
func (r BackfillRequest) window() (lines int, maxBytes int64, offset int64) {
	lines = MaxBackfillLines
	if r.MaxLines > 0 && r.MaxLines < lines {
		lines = r.MaxLines
	}
	if r.LimitLines > 0 && r.LimitLines < lines {
		lines = r.LimitLines
	}

	maxBytes = MaxBackfillBytes
	if r.MaxBytes > 0 && r.MaxBytes < maxBytes {
		maxBytes = r.MaxBytes
	}

	offset = r.FromOffset
	if offset < 0 {
		offset = 0
	}
	return lines, maxBytes, offset
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

// LogBackfill answers logs.read requests against the host's configured log
// sources. It holds no file, no descriptor and no position: every read goes
// through the BackfillReader it was built with, which is the follower's
// read-only path. One LogBackfill is shared by the channel's router and is safe
// for concurrent use — it carries no mutable state, and the reader it calls
// guards its own.
type LogBackfill struct {
	// sources is the snapshot of configured log sources keyed by id. It is
	// fixed at construction: a config.sync push that changes the sources takes
	// effect by building a new LogBackfill, not by mutating this one.
	sources map[string]config.LogSource

	// reader is the read-only log follower: TailerBackfillReader in the agent,
	// a fake in tests.
	reader BackfillReader

	// logger receives the handler's records — a source id and a count, never a
	// line's text and never a token.
	logger *slog.Logger
}

// NewLogBackfill returns the handler over sources that reads through reader.
//
// The sources are copied, allowed_roots included, so a later change to the
// caller's slice cannot widen what this handler will read. A duplicate id keeps
// the first definition, which only decides what a hand-built list in a test
// means: config validation refuses duplicate ids outright. A nil logger becomes
// slog.Default(), and a nil reader is kept as one so Read can report it rather
// than panic.
func NewLogBackfill(sources []config.LogSource, reader BackfillReader, log *slog.Logger) *LogBackfill {
	if log == nil {
		log = slog.Default()
	}

	byID := make(map[string]config.LogSource, len(sources))
	for _, src := range sources {
		if _, dup := byID[src.ID]; dup {
			continue
		}
		cloned := src
		if src.AllowedRoots != nil {
			cloned.AllowedRoots = append([]string(nil), src.AllowedRoots...)
		}
		byID[src.ID] = cloned
	}

	return &LogBackfill{sources: byID, reader: reader, logger: log}
}

// Read delivers one bounded window of a configured log source's file.
//
// The order of the checks is the point of the handler. The source id is looked
// up in the configured set first, so a request can only name a file the host
// administrator configured; an unknown id is CodeUnknownSource and the reader
// is never called. The stored source's path is then re-checked against its
// allowed_roots, so an out-of-root read is refused even if the source was
// tampered with after config validation; that refusal is CodePathNotAllowed and
// again nothing is opened. Only then is the reader called.
//
// Lines reach emit with a seq starting at 1 for each call — the numbering the
// router puts on its stream.data frames — and the tailer.Line travels with its
// timestamp, level and message untouched, its own Seq set to that same ordinal.
// Classifying a line is the control plane's job: a level the agent rewrote
// would be a lie the operator could not see. The window stops at whichever
// bound is reached first — the clamped line limit or the clamped byte limit —
// and the returned count is the number of lines emit accepted.
//
// An error from emit means the stream or the peer went away: the read stops
// there and the error is returned wrapped with %w, so the router can tell its
// own hand-off failure from a read failure. A cancelled context is
// CodeCancelled rather than a read failure, because nothing was wrong with the
// file.
func (b *LogBackfill) Read(ctx context.Context, req BackfillRequest, emit func(seq uint64, line tailer.Line) error) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b == nil {
		return 0, &LogReadError{
			Code:    CodeInvalidPayload,
			Message: "logs.read was called on an unconfigured handler",
		}
	}
	if emit == nil {
		return 0, &LogReadError{
			Code:    CodeInvalidPayload,
			Message: "logs.read request has no destination for its lines",
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, cancelledBackfill(req.SourceID, err)
	}

	src, ok := b.sources[req.SourceID]
	if !ok {
		b.log().Warn("refusing logs.read for an unknown log source",
			slog.String("source_id", req.SourceID))
		return 0, &LogReadError{
			Code:    CodeUnknownSource,
			Message: fmt.Sprintf("log source %q is not configured on this host", req.SourceID),
			Err:     ErrLogSourceUnknown,
		}
	}

	if !allowedPath(src.Path, src.AllowedRoots) {
		b.log().Warn("refusing logs.read for a path outside its allowed roots",
			slog.String("source_id", src.ID))
		return 0, &LogReadError{
			Code:    CodePathNotAllowed,
			Message: fmt.Sprintf("log source %q names a path outside its allowed_roots", src.ID),
			Err:     ErrLogPathNotAllowed,
		}
	}

	if b.reader == nil {
		return 0, &LogReadError{
			Code:    CodeInternal,
			Message: "no backfill reader is configured",
			Err:     ErrNoBackfillReader,
		}
	}

	lineLimit, byteLimit, offset := req.window()

	lines, err := b.reader.ReadSince(ctx, src, offset, lineLimit, byteLimit)
	if err != nil {
		return 0, backfillReadError(src.ID, err)
	}

	delivered := 0
	var bytesUsed int64
	for _, line := range lines {
		// The byte bound is applied between lines, matching the tailer's own
		// ReadSince: the window stops once the text already delivered reaches
		// the limit, so the last line may carry the total up to one line past
		// it. Stopping mid-line would deliver a truncated line and make the
		// byte count the operator sees depend on where the cap fell.
		if delivered >= lineLimit || bytesUsed >= byteLimit {
			break
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return delivered, cancelledBackfill(src.ID, ctxErr)
		}

		seq := uint64(delivered + 1)
		out := line
		// The line's own Seq is the delivered ordinal, so a line and the frame
		// carrying it number alike. It already is that for a tailer read; a
		// reader that numbered differently cannot make the two disagree.
		out.Seq = int64(seq)
		if emitErr := emit(seq, out); emitErr != nil {
			return delivered, fmt.Errorf("channel: logs.read %s: emit line %d: %w", src.ID, seq, emitErr)
		}

		delivered++
		bytesUsed += int64(len(line.Message))
	}

	b.log().Info("logs.read backfill completed",
		slog.String("source_id", src.ID),
		slog.Int("lines", delivered),
		slog.Int("line_limit", lineLimit),
		slog.Int64("byte_limit", byteLimit),
		slog.Int64("from_offset", offset))

	return delivered, nil
}

// log returns the handler's logger, tolerating a struct-literal LogBackfill
// that was never through NewLogBackfill.
func (b *LogBackfill) log() *slog.Logger {
	if b != nil && b.logger != nil {
		return b.logger
	}
	return slog.Default()
}

// cancelledBackfill wraps a context failure as CodeCancelled. The cause is kept
// so errors.Is(err, context.Canceled) still holds on what Read returns.
func cancelledBackfill(sourceID string, cause error) *LogReadError {
	return &LogReadError{
		Code:    CodeCancelled,
		Message: fmt.Sprintf("logs.read for source %q was cancelled", sourceID),
		Err:     cause,
	}
}

// backfillReadError classifies a reader failure. A context failure is a
// cancellation, not a read failure, whichever layer noticed it; anything else
// is CodeInternal, which is the answer for a file the host's filesystem refused
// to open — the source exists, and the agent does not invent a code of its own
// for why a read failed.
func backfillReadError(sourceID string, err error) *LogReadError {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return cancelledBackfill(sourceID, err)
	}
	return &LogReadError{
		Code:    CodeInternal,
		Message: fmt.Sprintf("logs.read for source %q failed", sourceID),
		Err:     err,
	}
}

// ---------------------------------------------------------------------------
// Path containment
// ---------------------------------------------------------------------------

// allowedPath reports whether path lies inside one of roots.
//
// config.Validate already proved this when the source was loaded or pushed, and
// the check is repeated here on every read for the reason plan 0.4.3 gives: a
// compromised control plane must not be able to turn the agent into a reader
// for files the host administrator never allowed, and a check that ran once is
// one edit away from being bypassed by whatever the stored source says now.
//
// The comparison is separator-aware on purpose. A bare strings.HasPrefix would
// accept /var/log/fleetview2/app.log for the root /var/log/fleetview — a
// different directory whose name merely starts the same way — so both sides are
// cleaned and the path must start with the cleaned root plus a separator. A
// path carrying a ".." element is refused before cleaning and after it, which
// is the rule config validation applies to a source path and root: a ".." in a
// log path is never legitimate, so cleaning it away would only hide the
// tampering. A relative path, an empty path or an empty root list can never
// match, and a root that is itself malformed grants nothing while the remaining
// roots are still checked. A symlink planted inside a root is not resolved
// here: the reader applies its own symlink-resolving guard to the path it opens
// (config.ResolveLogPath, tailer.ReadSince), and this is the lexical gate in
// front of it.
func allowedPath(path string, roots []string) bool {
	if path == "" || len(roots) == 0 || hasParentElement(path) {
		return false
	}

	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) || hasParentElement(clean) {
		return false
	}

	for _, root := range roots {
		if root == "" || hasParentElement(root) {
			continue
		}
		cleanRoot := filepath.Clean(root)
		if !filepath.IsAbs(cleanRoot) || hasParentElement(cleanRoot) {
			continue
		}
		prefix := cleanRoot
		if !strings.HasSuffix(prefix, string(filepath.Separator)) {
			prefix += string(filepath.Separator)
		}
		if strings.HasPrefix(clean, prefix) {
			return true
		}
	}
	return false
}

// hasParentElement reports whether a path names a parent directory as one of
// its elements. Applied before cleaning, it catches a ".." that cleaning would
// resolve away; applied after, it catches the relative forms that survive. A
// file name containing two dots as characters (a..b.log) is not a parent
// element and passes both.
func hasParentElement(path string) bool {
	for _, element := range strings.Split(path, string(filepath.Separator)) {
		if element == ".." {
			return true
		}
	}
	return false
}
