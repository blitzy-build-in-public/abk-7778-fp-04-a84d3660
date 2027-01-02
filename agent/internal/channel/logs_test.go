// Tests for the logs.read backfill handler: which paths a request may reach,
// how wide a window it may read, and how the lines it delivers are numbered.
//
// What the handler is worth is what it refuses, and a refusal is decided before
// any file is opened. That is why every test here runs against a fake reader
// rather than a real file: the error alone cannot tell a handler that refused
// from a handler that read and then refused, and only the fake's call count can.
// The fake therefore records the arguments of every call it receives and never
// touches the filesystem.
package channel

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/tailer"
)

const (
	// logsTestSourceID is the id the harness configures its one source under.
	logsTestSourceID = "1"

	// logsReadTimeout bounds every context handed to Read: a handler that waited
	// on something fails the test instead of hanging it.
	logsReadTimeout = 5 * time.Second
)

// logsFakeReader stands in for the tailer's read path. Its window is scripted
// and its arguments are recorded, so a test can assert both what the handler
// asked a reader for and whether it asked at all.
type logsFakeReader struct {
	// lines is the window every call answers with, verbatim.
	lines []tailer.Line

	// err, when set, is the failure every call answers with, standing in for a
	// file the host's filesystem would not open.
	err error

	// calls counts the reads the handler asked for. It is the evidence a
	// refusal was decided before any read.
	calls int

	// source, offset, maxLines and maxBytes are the arguments of the most
	// recent call: the handler is responsible for clamping the bounds it passes
	// on, so what arrives here is what the reader may spend.
	source   config.LogSource
	offset   int64
	maxLines int
	maxBytes int64
}

// ReadSince records the request and answers with the scripted window. It checks
// its context before answering, as a real reader does, so a test can cancel
// underneath it.
func (r *logsFakeReader) ReadSince(
	ctx context.Context,
	source config.LogSource,
	offset int64,
	maxLines int,
	maxBytes int64,
) ([]tailer.Line, error) {
	r.calls++
	r.source = source
	r.offset = offset
	r.maxLines = maxLines
	r.maxBytes = maxBytes

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	return slices.Clone(r.lines), nil
}

// logsHarness is one configured log source inside a real temporary directory,
// the fake reader it reads through, and the handler under test.
type logsHarness struct {
	// base is the temporary directory the allowed root sits inside. It exists
	// so a test can name a sibling directory sharing the root's prefix.
	base string

	// root is the allowed root the configured source lives under.
	root string

	// source is the configured source, id logsTestSourceID, pointing at
	// root/app.log with root as its one allowed root.
	source config.LogSource

	// reader is the fake the handler calls.
	reader *logsFakeReader

	// backfill is the handler under test.
	backfill *LogBackfill
}

// newLogsHarness configures one source under a fresh temporary directory and
// builds the handler over it with lines as the reader's scripted window.
//
// The directory is real, so the tests that assert the handler wrote nothing can
// compare a listing of it before and after. The file itself is created only by
// the tests that need one, because the refusal cases must not depend on a file
// existing.
func newLogsHarness(t *testing.T, lines ...tailer.Line) *logsHarness {
	t.Helper()

	base := t.TempDir()
	root := filepath.Join(base, "fleetview")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("create allowed root %s: %v", root, err)
	}

	h := &logsHarness{
		base: base,
		root: root,
		source: config.LogSource{
			ID:           logsTestSourceID,
			Path:         filepath.Join(root, "app.log"),
			AllowedRoots: []string{root},
		},
		reader: &logsFakeReader{lines: lines},
	}
	h.backfill = NewLogBackfill([]config.LogSource{h.source}, h.reader, quietLogger())
	return h
}

// tamper replaces the stored source with one whose path is path and whose
// allowed_roots are roots, modelling a config.sync push that reached the agent
// without passing validation after the handler was built.
func (h *logsHarness) tamper(path string, roots []string) {
	src := h.backfill.sources[logsTestSourceID]
	src.Path = path
	src.AllowedRoots = roots
	h.backfill.sources[logsTestSourceID] = src
}

// logsDelivery is one (seq, line) pair the handler handed to emit.
type logsDelivery struct {
	seq  uint64
	line tailer.Line
}

// logsRead runs one Read with a bounded context and collects everything the
// handler emitted.
func logsRead(t *testing.T, b *LogBackfill, req BackfillRequest) (int, []logsDelivery, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), logsReadTimeout)
	defer cancel()

	return logsReadCtx(ctx, b, req)
}

// logsReadCtx is logsRead over a context the caller controls, for the cases
// that cancel one mid-read.
func logsReadCtx(ctx context.Context, b *LogBackfill, req BackfillRequest) (int, []logsDelivery, error) {
	var delivered []logsDelivery
	count, err := b.Read(ctx, req, func(seq uint64, line tailer.Line) error {
		delivered = append(delivered, logsDelivery{seq: seq, line: line})
		return nil
	})
	return count, delivered, err
}

// logsRequireRefusal asserts that err is a refusal carrying want as its channel
// code and that the reader was never called, and returns the LogReadError so
// the caller can reach its cause.
//
// The call count is the substance of the assertion: a handler that read the
// file and refused afterwards would return the same code, and the security
// property — nothing is opened for a source the host did not allow — would be
// broken without any test noticing.
func logsRequireRefusal(t *testing.T, err error, reader *logsFakeReader, want string) *LogReadError {
	t.Helper()

	if err == nil {
		t.Fatalf("Read succeeded, want a refusal carrying %q", want)
	}
	code, ok := LogReadCode(err)
	if !ok {
		t.Fatalf("Read error %v carries no channel code, want %q", err, want)
	}
	if code != want {
		t.Errorf("code = %q, want %q", code, want)
	}
	var logErr *LogReadError
	if !errors.As(err, &logErr) {
		t.Fatalf("Read error %v is not a *LogReadError", err)
	}
	if logErr.Message == "" {
		t.Error("refusal carries no handler-side message")
	}
	if reader.calls != 0 {
		t.Errorf("reader was called %d time(s), want 0: a refusal must be decided before any read",
			reader.calls)
	}
	return logErr
}

// logsRequireCancellation asserts that err reports a cancellation rather than a
// refusal or a read failure, and that the cause still answers errors.Is.
func logsRequireCancellation(t *testing.T, err error, cause error) {
	t.Helper()

	if err == nil {
		t.Fatal("Read succeeded, want a cancellation")
	}
	code, ok := LogReadCode(err)
	if !ok {
		t.Fatalf("Read error %v carries no channel code, want %q", err, CodeCancelled)
	}
	if code == CodePathNotAllowed || code == CodeUnknownSource {
		t.Errorf("code = %q, want a cancellation rather than a refusal", code)
	}
	if code != CodeCancelled {
		t.Errorf("code = %q, want %q", code, CodeCancelled)
	}
	if !errors.Is(err, cause) {
		t.Errorf("error %v does not wrap %v", err, cause)
	}
}

// logsSnapshot lists every entry under root with its mode, size and modification
// time, so a call that created, removed, truncated or touched anything in the
// tree changes the snapshot.
func logsSnapshot(t *testing.T, root string) []string {
	t.Helper()

	var entries []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		entries = append(entries, fmt.Sprintf("%s %s %d %d",
			rel, info.Mode(), info.Size(), info.ModTime().UTC().UnixNano()))
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	slices.Sort(entries)
	return entries
}

// logsLines returns n scripted lines with distinct timestamps, levels, offsets
// and messages, so a test can tell one line's delivery from another's.
func logsLines(n int) []tailer.Line {
	levels := []string{"debug", "info", "warn", "error"}
	base := time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)

	lines := make([]tailer.Line, n)
	offset := int64(0)
	for i := range lines {
		message := fmt.Sprintf("line %d: payment-gateway timeout", i+1)
		lines[i] = tailer.Line{
			Seq:     int64(i + 1),
			TS:      base.Add(time.Duration(i) * time.Second),
			Level:   levels[i%len(levels)],
			Message: message,
			Offset:  offset,
		}
		offset += int64(len(message)) + 1
	}
	return lines
}

// logsJoinPaths joins a root and its trailing elements with the platform
// separator, keeping any ".." element the caller puts in: filepath.Join would
// clean a traversal away, and the case that proves a raw traversal is refused
// needs one to survive.
func logsJoinPaths(root string, elements ...string) string {
	sep := string(filepath.Separator)
	return root + sep + strings.Join(elements, sep)
}

// ---------------------------------------------------------------------------
// Which sources a request may name
// ---------------------------------------------------------------------------

// A logs.read naming a source this host was never configured with is refused
// with CodeUnknownSource and nothing is read. A source_id is the only way a
// request names a file, so an id outside the configured set names no file at
// all: not a path, not a directory, not a guess. The cases below are the shapes
// a caller could try to reach the configured source by — padding it, numbering
// it differently, naming the path itself — and none of them matches.
func TestLogsReadRefusesAnUnknownSourceWithoutReading(t *testing.T) {
	t.Parallel()

	ids := []string{
		"nope",                       // a source that was never configured
		"",                           // no source named at all
		"2",                          // an id the host does not have
		"01",                         // the configured id with a leading zero
		"1 ",                         // the configured id padded
		"/var/log/fleetview/app.log", // the configured path where an id belongs
		"../1",                       // an id-shaped traversal
	}
	for _, id := range ids {
		t.Run(fmt.Sprintf("source_id=%q", id), func(t *testing.T) {
			t.Parallel()

			h := newLogsHarness(t, tailer.Line{
				Seq: 1, TS: time.Now().UTC(), Level: "info", Message: "must never be delivered",
			})

			count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: id})
			logErr := logsRequireRefusal(t, err, h.reader, CodeUnknownSource)
			if !errors.Is(logErr.Err, ErrLogSourceUnknown) {
				t.Errorf("cause = %v, want ErrLogSourceUnknown", logErr.Err)
			}
			if count != 0 {
				t.Errorf("count = %d, want 0", count)
			}
			if len(delivered) != 0 {
				t.Errorf("delivered %d line(s), want none", len(delivered))
			}
		})
	}
}

// A configured source whose stored path no longer lies inside its allowed_roots
// is refused at read time with CodePathNotAllowed, and nothing is read.
//
// config validation proved the path when the source was loaded or pushed, but a
// source arrives by a config.sync push from the control plane, so the check is
// repeated on every read: a compromised control plane must not be able to turn
// the agent into a reader for files the host administrator never allowed. Each
// case tampers with the source after the handler was built, which is exactly the
// situation the read-time check exists for.
func TestLogsReadRefusesATamperedPathWithoutReading(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// tamper rewrites the stored source, and is handed the harness so it can
		// build its path around the harness's own root.
		tamper func(h *logsHarness)
	}{
		{
			// filepath.Join cleans the traversal away, which is the shape a
			// tampered source takes once something has joined a fragment onto
			// the root: what is left is a clean path outside it.
			name: "a traversal resolved by the join",
			tamper: func(h *logsHarness) {
				h.tamper(filepath.Join(h.root, "..", "..", "etc", "shadow"), []string{h.root})
			},
		},
		{
			// The same escape spelled without cleaning. A ".." element has to be
			// refused before the path is cleaned, or cleaning would hide the
			// tampering instead of exposing it.
			name: "a traversal left in the path",
			tamper: func(h *logsHarness) {
				h.tamper(logsJoinPaths(h.root, "..", "..", "etc", "shadow"), []string{h.root})
			},
		},
		{
			// A sibling directory whose name merely starts with the root's: a
			// bare strings.HasPrefix would allow it, the separator-aware check
			// does not.
			name: "a sibling directory sharing the root's prefix",
			tamper: func(h *logsHarness) {
				h.tamper(filepath.Join(h.base, "fleetview2", "app.log"), []string{h.root})
			},
		},
		{
			// The root directory itself is not a file inside the root.
			name: "the allowed root itself",
			tamper: func(h *logsHarness) {
				h.tamper(h.root, []string{h.root})
			},
		},
		{
			// The stored path is the one that was configured, and a root list
			// that no longer covers it refuses it: the root moved, the source
			// did not.
			name: "the root no longer covers the path",
			tamper: func(h *logsHarness) {
				h.tamper(h.source.Path, []string{filepath.Join(h.base, "elsewhere")})
			},
		},
		{
			// No root grants nothing.
			name: "an empty root list",
			tamper: func(h *logsHarness) {
				h.tamper(h.source.Path, nil)
			},
		},
		{
			// A relative path cannot name a file inside an absolute root.
			name: "a relative path",
			tamper: func(h *logsHarness) {
				h.tamper("app.log", []string{h.root})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newLogsHarness(t, tailer.Line{
				Seq: 1, TS: time.Now().UTC(), Level: "info", Message: "must never be delivered",
			})
			tc.tamper(h)

			count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
			logErr := logsRequireRefusal(t, err, h.reader, CodePathNotAllowed)
			if !errors.Is(logErr.Err, ErrLogPathNotAllowed) {
				t.Errorf("cause = %v, want ErrLogPathNotAllowed", logErr.Err)
			}
			if count != 0 || len(delivered) != 0 {
				t.Errorf("Read = (%d, %d lines), want (0, 0)", count, len(delivered))
			}
		})
	}
}

// The contrast to the refusals above: a source whose path lies inside its root
// is read, and the reader is called exactly once with that source's own path and
// roots.
func TestLogsReadAllowsAConfiguredPathInsideItsRoot(t *testing.T) {
	t.Parallel()

	lines := logsLines(2)
	h := newLogsHarness(t, lines...)

	count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if h.reader.calls != 1 {
		t.Fatalf("reader calls = %d, want 1", h.reader.calls)
	}
	if h.reader.source.ID != h.source.ID || h.reader.source.Path != h.source.Path ||
		!slices.Equal(h.reader.source.AllowedRoots, h.source.AllowedRoots) {
		t.Errorf("reader source = %+v, want %+v", h.reader.source, h.source)
	}
	if count != len(lines) || len(delivered) != len(lines) {
		t.Errorf("Read = (%d, %d lines), want (%d, %d)", count, len(delivered), len(lines), len(lines))
	}
}

// allowedPath is the lexical gate, so its rules are worth stating on their own:
// containment is decided with a separator-aware prefix, any path that carries a
// parent element is refused before it is cleaned, and a root that is itself
// malformed grants nothing while the remaining roots are still checked.
func TestLogsAllowedPathIsSeparatorAwareAndRefusesTraversal(t *testing.T) {
	t.Parallel()

	const (
		root  = "/var/log/fleetview"
		other = "/var/log/other"
	)

	cases := []struct {
		name  string
		path  string
		roots []string
		want  bool
	}{
		{"a file directly inside the root", "/var/log/fleetview/app.log", []string{root}, true},
		{"a file nested below the root", "/var/log/fleetview/app/app.log", []string{root}, true},
		{"a root spelled with a trailing separator", "/var/log/fleetview/app.log", []string{root + "/"}, true},
		{"a root spelled with a doubled separator", "/var/log/fleetview/app.log", []string{"/var/log//fleetview"}, true},
		{"a path with a doubled separator", "/var/log/fleetview//app.log", []string{root}, true},
		{"a name that merely contains two dots", "/var/log/fleetview/a..b.log", []string{root}, true},
		{"the second root covers the path", "/var/log/other/app.log", []string{root, other}, true},
		{"a malformed root beside a covering one", "/var/log/fleetview/app.log", []string{"", root}, true},
		{"the root directory itself", root, []string{root}, false},
		{"a sibling sharing the root's prefix", "/var/log/fleetview2/app.log", []string{root}, false},
		{"a parent of the root", "/var/log/app.log", []string{root}, false},
		{"a parent element left in the path", "/var/log/fleetview/../shadow", []string{root}, false},
		{"a traversal that leaves the root", "/var/log/fleetview/app/../../etc/shadow", []string{root}, false},
		{"a parent element at the end", "/var/log/fleetview/app/..", []string{root}, false},
		{"a relative path", "app.log", []string{root}, false},
		{"a relative path that climbs out", "../fleetview/app.log", []string{root}, false},
		{"an empty path", "", []string{root}, false},
		{"no roots configured", "/var/log/fleetview/app.log", nil, false},
		{"an empty root", "/var/log/fleetview/app.log", []string{""}, false},
		{"only a malformed root", "/var/log/fleetview/app.log", []string{"/var/log/../log/fleetview"}, false},
		{"a relative root", "/var/log/fleetview/app.log", []string{"var/log/fleetview"}, false},
		{"a root at the filesystem root", "/var/log/fleetview/app.log", []string{"/"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := allowedPath(tc.path, tc.roots); got != tc.want {
				t.Errorf("allowedPath(%q, %v) = %t, want %t", tc.path, tc.roots, got, tc.want)
			}
		})
	}
}

// The handler keeps its own copy of the sources it was built with, allowed_roots
// included: a change to the slice the caller passed cannot widen what the handler
// will read, so a caller holding a longer-lived list of sources cannot grow the
// agent's reach behind its back.
func TestLogsNewLogBackfillCopiesTheSourcesItWasGiven(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "fleetview")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("create allowed root %s: %v", root, err)
	}
	configured := config.LogSource{
		ID:           logsTestSourceID,
		Path:         filepath.Join(root, "app.log"),
		AllowedRoots: []string{root},
	}

	sources := []config.LogSource{configured}
	reader := &logsFakeReader{lines: logsLines(1)}
	backfill := NewLogBackfill(sources, reader, quietLogger())

	// Widen the caller's copy after construction: a path outside the root and an
	// extra root that would cover it.
	sources[0].Path = "/etc/shadow"
	sources[0].AllowedRoots = append(sources[0].AllowedRoots, "/etc")

	count, _, err := logsRead(t, backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if reader.calls != 1 {
		t.Fatalf("reader calls = %d, want 1", reader.calls)
	}
	if reader.source.Path != configured.Path {
		t.Errorf("reader path = %q, want the path configured at construction %q", reader.source.Path, configured.Path)
	}
	if !slices.Equal(reader.source.AllowedRoots, configured.AllowedRoots) {
		t.Errorf("reader roots = %v, want %v", reader.source.AllowedRoots, configured.AllowedRoots)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
}

// ---------------------------------------------------------------------------
// How wide a window a request may read
// ---------------------------------------------------------------------------

// Every bound a request carries is clamped rather than trusted: a request for a
// wider window than the agent allows is answered with the widest window the
// agent allows, and a request that names no bound is answered with that same
// ceiling. The reader is handed the clamped bounds, so no request can make it
// read further than the window needs.
func TestLogsReadClampsTheWindowBounds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		req        BackfillRequest
		wantLines  int
		wantBytes  int64
		wantOffset int64
	}{
		{
			name: "bounds far over the ceilings are clamped to them",
			req: BackfillRequest{
				SourceID: logsTestSourceID, MaxLines: 99999, MaxBytes: 1 << 40,
			},
			wantLines: MaxBackfillLines, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name:      "an unset window is answered with the ceilings",
			req:       BackfillRequest{SourceID: logsTestSourceID},
			wantLines: MaxBackfillLines, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name: "a negative window is answered with the ceilings and the file start",
			req: BackfillRequest{
				SourceID: logsTestSourceID, MaxLines: -3, MaxBytes: -1, FromOffset: -9,
			},
			wantLines: MaxBackfillLines, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name: "a window inside the ceilings passes through unchanged",
			req: BackfillRequest{
				SourceID: logsTestSourceID, MaxLines: 25, MaxBytes: 4096, FromOffset: 512,
			},
			wantLines: 25, wantBytes: 4096, wantOffset: 512,
		},
		{
			name:      "a page size below max_lines tightens the window",
			req:       BackfillRequest{SourceID: logsTestSourceID, MaxLines: 100, LimitLines: 5},
			wantLines: 5, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name:      "a page size above max_lines cannot widen it",
			req:       BackfillRequest{SourceID: logsTestSourceID, MaxLines: 7, LimitLines: 99999},
			wantLines: 7, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name:      "a page size on its own is clamped to the ceiling",
			req:       BackfillRequest{SourceID: logsTestSourceID, LimitLines: 99999},
			wantLines: MaxBackfillLines, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
		{
			name:      "a page size with no other line bound is honoured",
			req:       BackfillRequest{SourceID: logsTestSourceID, LimitLines: 40},
			wantLines: 40, wantBytes: MaxBackfillBytes, wantOffset: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newLogsHarness(t)

			count, _, err := logsRead(t, h.backfill, tc.req)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if h.reader.calls != 1 {
				t.Fatalf("reader calls = %d, want 1", h.reader.calls)
			}
			if h.reader.maxLines != tc.wantLines {
				t.Errorf("reader maxLines = %d, want %d", h.reader.maxLines, tc.wantLines)
			}
			if h.reader.maxBytes != tc.wantBytes {
				t.Errorf("reader maxBytes = %d, want %d", h.reader.maxBytes, tc.wantBytes)
			}
			if h.reader.offset != tc.wantOffset {
				t.Errorf("reader offset = %d, want %d", h.reader.offset, tc.wantOffset)
			}
			if h.reader.maxLines <= 0 || h.reader.maxBytes <= 0 {
				t.Errorf("reader bounds = (%d lines, %d bytes), want both positive: no request may leave the reader unbounded",
					h.reader.maxLines, h.reader.maxBytes)
			}
			if count != 0 {
				t.Errorf("count = %d, want 0 for a reader with no lines", count)
			}
		})
	}
}

// The line bound holds on the way out as well as on the way in: a reader that
// answers with a wider window than it was asked for cannot make the handler
// deliver more lines than the request's clamped bound.
func TestLogsReadStopsAtTheLineBound(t *testing.T) {
	t.Parallel()

	h := newLogsHarness(t, logsLines(9)...)

	count, delivered, err := logsRead(t, h.backfill, BackfillRequest{
		SourceID: logsTestSourceID,
		MaxLines: 3,
	})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if h.reader.maxLines != 3 {
		t.Errorf("reader maxLines = %d, want 3", h.reader.maxLines)
	}
	if count != 3 || len(delivered) != 3 {
		t.Fatalf("Read = (%d, %d lines), want (3, 3) out of the reader's 9", count, len(delivered))
	}
	for i, d := range delivered {
		if d.seq != uint64(i+1) {
			t.Errorf("delivery %d seq = %d, want %d", i, d.seq, i+1)
		}
	}
}

// The byte bound stops the window between lines, never inside one: the line that
// carries the total past the limit is still delivered whole, so the operator
// never sees a truncated line and the count never depends on where the cap fell.
func TestLogsReadStopsAtTheByteBound(t *testing.T) {
	t.Parallel()

	// Every message is six bytes, so the arithmetic below is exact.
	lines := make([]tailer.Line, 4)
	for i := range lines {
		lines[i] = tailer.Line{
			Seq:     int64(i + 1),
			TS:      time.Date(2026, 5, 4, 10, 15, 30+i, 0, time.UTC),
			Level:   "info",
			Message: fmt.Sprintf("line%02d", i+1),
		}
	}

	cases := []struct {
		name     string
		maxBytes int64
		want     int
	}{
		{"a bound that carries two lines", 10, 2},
		{"a bound below one line still delivers one whole", 1, 1},
		{"a bound that carries the whole window", 6 * 4, 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newLogsHarness(t, lines...)

			count, delivered, err := logsRead(t, h.backfill, BackfillRequest{
				SourceID: logsTestSourceID,
				MaxBytes: tc.maxBytes,
			})
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if h.reader.maxBytes != tc.maxBytes {
				t.Errorf("reader maxBytes = %d, want %d", h.reader.maxBytes, tc.maxBytes)
			}
			if count != tc.want || len(delivered) != tc.want {
				t.Fatalf("Read = (%d, %d lines), want (%d, %d)", count, len(delivered), tc.want, tc.want)
			}
			for i, d := range delivered {
				if len(d.line.Message) != 6 {
					t.Errorf("delivery %d message %q is %d bytes, want the line delivered whole at 6",
						i, d.line.Message, len(d.line.Message))
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// How the delivered lines are numbered
// ---------------------------------------------------------------------------

// Lines reach emit numbered from 1 within the call — the seq the router puts on
// its stream.data frames — so a gap in the numbers the control plane sees means
// a frame was lost. Each line travels with its timestamp, level, offset and
// message untouched: classifying a line is the control plane's job, and a level
// the agent rewrote would be a lie the operator could not see.
func TestLogsReadNumbersLinesFromOneAndDeliversThemUnmodified(t *testing.T) {
	t.Parallel()

	scripted := logsLines(4)
	h := newLogsHarness(t, scripted...)

	count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if count != len(scripted) {
		t.Errorf("count = %d, want %d: the count is the number of lines emit accepted", count, len(scripted))
	}
	if len(delivered) != len(scripted) {
		t.Fatalf("emitted %d line(s), want %d", len(delivered), len(scripted))
	}

	for i, d := range delivered {
		wantSeq := uint64(i + 1)
		want := scripted[i]
		if d.seq != wantSeq {
			t.Errorf("delivery %d seq = %d, want %d", i, d.seq, wantSeq)
		}
		if d.line.Seq != int64(wantSeq) {
			t.Errorf("delivery %d line.Seq = %d, want %d", i, d.line.Seq, wantSeq)
		}
		if d.line.Message != want.Message {
			t.Errorf("delivery %d message = %q, want %q", i, d.line.Message, want.Message)
		}
		if d.line.Level != want.Level {
			t.Errorf("delivery %d level = %q, want %q", i, d.line.Level, want.Level)
		}
		if !d.line.TS.Equal(want.TS) {
			t.Errorf("delivery %d ts = %s, want %s", i, d.line.TS, want.TS)
		}
		if d.line.Offset != want.Offset {
			t.Errorf("delivery %d offset = %d, want %d", i, d.line.Offset, want.Offset)
		}
	}
}

// A reader that numbered its window differently cannot make the line and the
// frame carrying it disagree: the handler sets the same ordinal on both.
func TestLogsReadRenumbersAReaderThatNumberedItsWindowDifferently(t *testing.T) {
	t.Parallel()

	scripted := []tailer.Line{
		{Seq: 100, TS: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC), Level: "info", Message: "first"},
		{Seq: 101, TS: time.Date(2026, 5, 4, 10, 15, 31, 0, time.UTC), Level: "warn", Message: "second"},
	}
	h := newLogsHarness(t, scripted...)

	count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if count != len(scripted) || len(delivered) != len(scripted) {
		t.Fatalf("Read = (%d, %d lines), want (%d, %d)", count, len(delivered), len(scripted), len(scripted))
	}
	for i, d := range delivered {
		wantSeq := uint64(i + 1)
		if d.seq != wantSeq {
			t.Errorf("delivery %d seq = %d, want %d", i, d.seq, wantSeq)
		}
		if d.line.Seq != int64(wantSeq) {
			t.Errorf("delivery %d line.Seq = %d, want %d", i, d.line.Seq, wantSeq)
		}
		if d.line.Message != scripted[i].Message {
			t.Errorf("delivery %d message = %q, want %q", i, d.line.Message, scripted[i].Message)
		}
	}
}

// ---------------------------------------------------------------------------
// What happens when something goes wrong
// ---------------------------------------------------------------------------

// A failure from emit means the stream or the peer went away, so the read stops
// there and the error is returned with %w. errors.Is reaches the sentinel the
// caller returned, and the error carries no channel code of its own: the router
// tells its own hand-off failure from a read failure by that absence.
func TestLogsReadStopsAndReturnsAnEmitFailure(t *testing.T) {
	t.Parallel()

	h := newLogsHarness(t, logsLines(4)...)
	sentinel := errors.New("the stream is gone")

	ctx, cancel := context.WithTimeout(context.Background(), logsReadTimeout)
	defer cancel()

	attempts := 0
	count, err := h.backfill.Read(ctx, BackfillRequest{SourceID: logsTestSourceID},
		func(uint64, tailer.Line) error {
			attempts++
			if attempts == 2 {
				return sentinel
			}
			return nil
		})

	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want it to wrap %v", err, sentinel)
	}
	if attempts != 2 {
		t.Errorf("emit attempts = %d, want 2: the read stops at the line emit refused", attempts)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1: the line emit accepted is the last one delivered", count)
	}
	if h.reader.calls != 1 {
		t.Errorf("reader calls = %d, want 1", h.reader.calls)
	}
	if code, ok := LogReadCode(err); ok {
		t.Errorf("code = %q, want no channel code on an emit failure", code)
	}
}

// A cancelled request is a cancellation rather than a refusal or a read failure:
// the router maps its code to cancelled, and the dashboard tells the operator
// they stopped waiting rather than that the file was unreadable. Every path that
// can notice the cancellation reports the same code and keeps the cause reachable.
func TestLogsReadReportsCancellationRatherThanAReadFailure(t *testing.T) {
	t.Parallel()

	t.Run("cancelled before any source is looked up", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t, logsLines(2)...)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		count, delivered, err := logsReadCtx(ctx, h.backfill, BackfillRequest{SourceID: "nope"})
		logsRequireCancellation(t, err, context.Canceled)
		if h.reader.calls != 0 {
			t.Errorf("reader was called %d time(s), want 0", h.reader.calls)
		}
		if count != 0 || len(delivered) != 0 {
			t.Errorf("Read = (%d, %d lines), want (0, 0)", count, len(delivered))
		}
	})

	t.Run("cancelled between two lines", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t, logsLines(4)...)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		attempts := 0
		count, err := h.backfill.Read(ctx, BackfillRequest{SourceID: logsTestSourceID},
			func(uint64, tailer.Line) error {
				attempts++
				cancel()
				return nil
			})

		logsRequireCancellation(t, err, context.Canceled)
		if attempts != 1 {
			t.Errorf("emit attempts = %d, want 1: the window stops at the line whose delivery cancelled it", attempts)
		}
		if count != 1 {
			t.Errorf("count = %d, want 1: the line emit accepted is still reported", count)
		}
		if h.reader.calls != 1 {
			t.Errorf("reader calls = %d, want 1", h.reader.calls)
		}
	})

	t.Run("the reader reports the cancellation", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t)
		h.reader.err = context.Canceled

		count, _, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
		logsRequireCancellation(t, err, context.Canceled)
		if h.reader.calls != 1 {
			t.Errorf("reader calls = %d, want 1", h.reader.calls)
		}
		if count != 0 {
			t.Errorf("count = %d, want 0", count)
		}
	})

	t.Run("the reader reports its deadline", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t)
		h.reader.err = context.DeadlineExceeded

		count, _, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
		logsRequireCancellation(t, err, context.DeadlineExceeded)
		if count != 0 {
			t.Errorf("count = %d, want 0", count)
		}
	})
}

// A reader failure that is not a cancellation is CodeInternal with the cause
// wrapped. The source is configured and its path was allowed, so as far as the
// handler knows the file is one it may read, and the agent invents no code of
// its own for why the host's filesystem refused it.
func TestLogsReadClassifiesAReaderFailureAsInternal(t *testing.T) {
	t.Parallel()

	h := newLogsHarness(t)
	h.reader.err = &os.PathError{Op: "open", Path: h.source.Path, Err: os.ErrPermission}

	count, delivered, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err == nil {
		t.Fatal("Read succeeded, want the reader's failure")
	}
	code, ok := LogReadCode(err)
	if !ok {
		t.Fatalf("Read error %v carries no channel code", err)
	}
	if code != CodeInternal {
		t.Errorf("code = %q, want %q", code, CodeInternal)
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Errorf("error %v does not wrap the reader's cause", err)
	}
	if count != 0 || len(delivered) != 0 {
		t.Errorf("Read = (%d, %d lines), want (0, 0)", count, len(delivered))
	}
}

// The three ways a logs.read can arrive without something to work with — a
// handler with no reader, a request with no destination for its lines, and a nil
// handler — are reported rather than panicked on, so the router answers each with
// a stream.error the dashboard can show.
func TestLogsReadReportsAHandlerWithoutAReaderOrADestination(t *testing.T) {
	t.Parallel()

	t.Run("no reader configured", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t)
		h.backfill = NewLogBackfill([]config.LogSource{h.source}, nil, quietLogger())

		count, _, err := logsRead(t, h.backfill, BackfillRequest{SourceID: logsTestSourceID})
		if err == nil {
			t.Fatal("Read succeeded, want a refusal naming the missing reader")
		}
		if code, ok := LogReadCode(err); !ok || code != CodeInternal {
			t.Errorf("code = %q (ok=%t), want %q", code, ok, CodeInternal)
		}
		if !errors.Is(err, ErrNoBackfillReader) {
			t.Errorf("error %v does not wrap ErrNoBackfillReader", err)
		}
		if count != 0 {
			t.Errorf("count = %d, want 0", count)
		}
	})

	t.Run("no destination for the lines", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t, logsLines(2)...)
		ctx, cancel := context.WithTimeout(context.Background(), logsReadTimeout)
		defer cancel()

		count, err := h.backfill.Read(ctx, BackfillRequest{SourceID: logsTestSourceID}, nil)
		if err == nil {
			t.Fatal("Read succeeded, want a refusal naming the missing destination")
		}
		if code, ok := LogReadCode(err); !ok || code != CodeInvalidPayload {
			t.Errorf("code = %q (ok=%t), want %q", code, ok, CodeInvalidPayload)
		}
		if h.reader.calls != 0 {
			t.Errorf("reader was called %d time(s), want 0", h.reader.calls)
		}
		if count != 0 {
			t.Errorf("count = %d, want 0", count)
		}
	})

	t.Run("a nil handler", func(t *testing.T) {
		t.Parallel()

		var b *LogBackfill
		ctx, cancel := context.WithTimeout(context.Background(), logsReadTimeout)
		defer cancel()

		count, err := b.Read(ctx, BackfillRequest{SourceID: logsTestSourceID},
			func(uint64, tailer.Line) error { return nil })
		if err == nil {
			t.Fatal("Read succeeded, want a refusal from an unconfigured handler")
		}
		if code, ok := LogReadCode(err); !ok || code != CodeInvalidPayload {
			t.Errorf("code = %q (ok=%t), want %q", code, ok, CodeInvalidPayload)
		}
		if count != 0 {
			t.Errorf("count = %d, want 0", count)
		}
	})

	t.Run("a nil context", func(t *testing.T) {
		t.Parallel()

		h := newLogsHarness(t, logsLines(2)...)

		// A nil context is read as context.Background() rather than dereferenced,
		// so a caller that passes one gets its lines instead of panicking inside
		// the agent's channel loop.
		count, err := h.backfill.Read(nil, BackfillRequest{SourceID: logsTestSourceID},
			func(uint64, tailer.Line) error { return nil })
		if err != nil {
			t.Fatalf("Read with a nil context: %v", err)
		}
		if h.reader.calls != 1 {
			t.Errorf("reader calls = %d, want 1", h.reader.calls)
		}
		if count != 2 {
			t.Errorf("count = %d, want 2", count)
		}
	})
}

// ---------------------------------------------------------------------------
// What the constructor tolerates, and what a failure reads like
// ---------------------------------------------------------------------------

// NewLogBackfill tolerates the two things a hand-built source list and an unwired
// logger hand it: a nil logger becomes slog.Default() so no read is lost to a
// missing logger, and a duplicate id keeps the first definition, so a later entry
// cannot silently take over an id that was already configured.
func TestLogsNewLogBackfillDefaultsAndDuplicateSourceIDs(t *testing.T) {
	// Not parallel: it installs a quiet slog default for the length of the test
	// instead of letting the handler's records reach the test binary's stderr.
	previous := slog.Default()
	slog.SetDefault(quietLogger())
	t.Cleanup(func() { slog.SetDefault(previous) })

	root := filepath.Join(t.TempDir(), "fleetview")
	first := config.LogSource{
		ID: logsTestSourceID, Path: filepath.Join(root, "app.log"), AllowedRoots: []string{root},
	}
	second := config.LogSource{
		ID: logsTestSourceID, Path: filepath.Join(root, "other.log"), AllowedRoots: []string{root},
	}

	reader := &logsFakeReader{lines: logsLines(1)}
	backfill := NewLogBackfill([]config.LogSource{first, second}, reader, nil)

	count, _, err := logsRead(t, backfill, BackfillRequest{SourceID: logsTestSourceID})
	if err != nil {
		t.Fatalf("Read over a handler built with a nil logger: %v", err)
	}
	if reader.calls != 1 {
		t.Fatalf("reader calls = %d, want 1", reader.calls)
	}
	if reader.source.Path != first.Path {
		t.Errorf("reader path = %q, want the first definition %q", reader.source.Path, first.Path)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
}

// A source configured with no allowed_roots grants nothing, and the constructor
// must not manufacture a root list for it: a nil list stays nil, exactly as
// configured. allowedPath refuses an empty root list, so a logs.read naming that
// source is answered with CodePathNotAllowed before any reader is called and
// nothing is opened — the source is configured, which is what separates this
// refusal from an unknown source.
func TestLogsNewLogBackfillKeepsANilRootListNilAndRefusesItsRead(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "fleetview")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("create directory %s: %v", root, err)
	}
	configured := config.LogSource{
		ID:           logsTestSourceID,
		Path:         filepath.Join(root, "app.log"),
		AllowedRoots: nil,
	}

	reader := &logsFakeReader{lines: logsLines(1)}
	// A nil root list must survive construction without a panic and without
	// turning into an empty non-nil slice.
	backfill := NewLogBackfill([]config.LogSource{configured}, reader, quietLogger())

	stored, ok := backfill.sources[logsTestSourceID]
	if !ok {
		t.Fatalf("the handler holds no source %q", logsTestSourceID)
	}
	if stored.AllowedRoots != nil {
		t.Errorf("stored allowed_roots = %#v (nil=%t), want nil: a source with no roots must keep none",
			stored.AllowedRoots, stored.AllowedRoots == nil)
	}

	count, delivered, err := logsRead(t, backfill, BackfillRequest{SourceID: logsTestSourceID})
	logErr := logsRequireRefusal(t, err, reader, CodePathNotAllowed)
	if !errors.Is(err, ErrLogPathNotAllowed) {
		t.Errorf("error %v (cause %v) does not wrap ErrLogPathNotAllowed", logErr, logErr.Err)
	}
	if count != 0 || len(delivered) != 0 {
		t.Errorf("Read = (%d, %d lines), want (0, 0)", count, len(delivered))
	}
}

// LogReadError renders its code in its text as well as carrying it in the
// struct, so a refusal shows what failed wherever the error is logged or
// returned, and Unwrap keeps the cause reachable.
func TestLogsReadErrorRendersItsCodeAndCause(t *testing.T) {
	t.Parallel()

	cause := errors.New("the file went away")
	cases := []struct {
		name string
		err  *LogReadError
		want []string
	}{
		{
			name: "the code alone",
			err:  &LogReadError{Code: CodePathNotAllowed},
			want: []string{CodePathNotAllowed},
		},
		{
			name: "the code with an explanation",
			err:  &LogReadError{Code: CodePathNotAllowed, Message: "path is outside its allowed_roots"},
			want: []string{CodePathNotAllowed, "path is outside its allowed_roots"},
		},
		{
			name: "the code with a cause",
			err:  &LogReadError{Code: CodeInternal, Err: cause},
			want: []string{CodeInternal, cause.Error()},
		},
		{
			name: "the code with both",
			err: &LogReadError{
				Code:    CodeUnknownSource,
				Message: "the source is not configured",
				Err:     ErrLogSourceUnknown,
			},
			want: []string{CodeUnknownSource, "the source is not configured", ErrLogSourceUnknown.Error()},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := tc.err.Error()
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("Error() = %q, want it to contain %q", got, want)
				}
			}
			if tc.err.Err != nil && !errors.Is(tc.err, tc.err.Err) {
				t.Errorf("errors.Is(%v, %v) = false, want the cause unwrapped", tc.err, tc.err.Err)
			}
		})
	}
}

// LogReadCode reports a channel code only when the failure carries one. The
// router answers a failure with no code of its own using CodeInternal, so a
// *LogReadError whose Code is empty has to read as uncoded rather than as a code
// of "" — an empty string is not a code the control plane can map — and so does
// any failure that is not a *LogReadError at all. Wrapping changes neither
// answer: the code travels on the failure the chain reaches.
func TestLogsReadCodeReportsOnlyACodeTheFailureCarries(t *testing.T) {
	t.Parallel()

	coded := &LogReadError{Code: CodePathNotAllowed, Message: "path is outside its allowed_roots"}
	uncoded := &LogReadError{}
	plain := errors.New("the stream is gone")

	cases := []struct {
		name     string
		err      error
		wantCode string
		wantOK   bool
	}{
		{"a coded failure", coded, CodePathNotAllowed, true},
		{"a failure carrying no code", uncoded, "", false},
		{"an error that is not a LogReadError", plain, "", false},
		{"a coded failure wrapped", fmt.Errorf("logs.read: %w", coded), CodePathNotAllowed, true},
		{"an uncoded failure wrapped", fmt.Errorf("logs.read: %w", uncoded), "", false},
		{"a plain error wrapped", fmt.Errorf("logs.read: %w", plain), "", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, ok := LogReadCode(tc.err)
			if code != tc.wantCode || ok != tc.wantOK {
				t.Errorf("LogReadCode(%v) = (%q, %t), want (%q, %t)",
					tc.err, code, ok, tc.wantCode, tc.wantOK)
			}
		})
	}
}

// The adapter over the follower refuses rather than panicking when it has no
// tailer to ask: a misassembled router answers logs.read with a stream error
// instead of taking the agent's channel loop down.
func TestLogsTailerBackfillReaderWithoutATailerRefuses(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), logsReadTimeout)
	defer cancel()

	reader := NewTailerBackfillReader(nil)
	source := config.LogSource{
		ID:           logsTestSourceID,
		Path:         "/var/log/fleetview/app.log",
		AllowedRoots: []string{"/var/log/fleetview"},
	}
	lines, err := reader.ReadSince(ctx, source, 0, 10, MaxBackfillBytes)
	if err == nil {
		t.Fatalf("ReadSince returned %d line(s) and no error, want a refusal", len(lines))
	}
	if !errors.Is(err, ErrNoBackfillReader) {
		t.Errorf("error %v does not wrap ErrNoBackfillReader", err)
	}
	if len(lines) != 0 {
		t.Errorf("lines = %d, want none", len(lines))
	}
}

// ---------------------------------------------------------------------------
// What the handler leaves behind
// ---------------------------------------------------------------------------

// The backfill is read-only in the strictest sense: it opens nothing, writes
// nothing, never truncates, keeps no position file and hands the reader the
// request's own from_offset rather than a position it moved. The live follower
// alone owns the stored positions, so a backfill that moved them would make the
// dashboard's history skip or repeat lines.
func TestLogsReadLeavesTheFilesystemAndTheOffsetUntouched(t *testing.T) {
	t.Parallel()

	lines := logsLines(3)
	h := newLogsHarness(t, lines...)

	content := "2026-05-04T10:15:30Z info listener started\n" +
		"2026-05-04T10:15:31Z error payment-gateway timeout\n"
	if err := os.WriteFile(h.source.Path, []byte(content), 0o640); err != nil {
		t.Fatalf("write the configured log file: %v", err)
	}
	before := logsSnapshot(t, h.base)

	for _, offset := range []int64{0, 512} {
		count, _, err := logsRead(t, h.backfill, BackfillRequest{
			SourceID:   logsTestSourceID,
			FromOffset: offset,
		})
		if err != nil {
			t.Fatalf("Read at from_offset %d: %v", offset, err)
		}
		if count != len(lines) {
			t.Errorf("Read at from_offset %d delivered %d line(s), want %d", offset, count, len(lines))
		}
		if h.reader.offset != offset {
			t.Errorf("reader offset = %d, want the request's from_offset %d: the backfill asks for a read and never writes a position",
				h.reader.offset, offset)
		}
	}

	if after := logsSnapshot(t, h.base); !slices.Equal(before, after) {
		t.Errorf("the temporary tree changed during the reads:\n  before: %s\n  after:  %s",
			strings.Join(before, "\n          "), strings.Join(after, "\n          "))
	}
	got, err := os.ReadFile(h.source.Path)
	if err != nil {
		t.Fatalf("re-read the configured log file: %v", err)
	}
	if string(got) != content {
		t.Errorf("the log file's bytes changed to %q, want %q", got, content)
	}
}
