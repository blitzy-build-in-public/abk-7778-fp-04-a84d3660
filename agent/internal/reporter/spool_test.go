package reporter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// openSpoolAt opens the spool kept in dir with no logger and no token of its own, so the
// spool's warnings travel through slog.Default() — which captureLogs redirects for a test that
// asserts on them.
func openSpoolAt(t *testing.T, dir string, maxBytes int64) *Spool {
	t.Helper()
	sp, err := OpenSpool(dir, maxBytes, nil, "")
	if err != nil {
		t.Fatalf("OpenSpool(%q, %d, nil, \"\"): %v", dir, maxBytes, err)
	}
	return sp
}

func mustAppend(t *testing.T, sp *Spool, rec []byte) {
	t.Helper()
	if err := sp.Append(rec); err != nil {
		t.Fatalf("Append(%q): %v", rec, err)
	}
}

func mustPeek(t *testing.T, sp *Spool, max int) [][]byte {
	t.Helper()
	recs, err := sp.Peek(max)
	if err != nil {
		t.Fatalf("Peek(%d): %v", max, err)
	}
	return recs
}

func mustAck(t *testing.T, sp *Spool, n int) {
	t.Helper()
	if err := sp.Ack(n); err != nil {
		t.Fatalf("Ack(%d): %v", n, err)
	}
}

func mustDrain(t *testing.T, sp *Spool, max int) [][]byte {
	t.Helper()
	recs, err := sp.Drain(max)
	if err != nil {
		t.Fatalf("Drain(%d): %v", max, err)
	}
	return recs
}

// reportRecord builds the i-th report-shaped record. Every record it returns has the same
// width, so a test can size the spool cap in whole records without depending on how many
// digits the index has.
func reportRecord(i int) []byte {
	return fmt.Appendf(nil, `{"sequence":%04d}`, i)
}

// joinRecords renders records exactly as the records file holds them: one per line.
func joinRecords(records ...[]byte) []byte {
	var b bytes.Buffer
	for _, rec := range records {
		b.Write(rec)
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// onDiskBytes is the space the records occupy in the file: each payload plus its terminator.
func onDiskBytes(records ...[]byte) int64 {
	var n int64
	for _, rec := range records {
		n += int64(len(rec)) + 1
	}
	return n
}

func wantRecords(t *testing.T, got [][]byte, want ...[]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records %q, want %d records %q", len(got), got, len(want), want)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Errorf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func recordsFile(t *testing.T, dir string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, spoolRecordsFile))
	if err != nil {
		t.Fatalf("read records file: %v", err)
	}
	return b
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

// wantOnlyFiles fails unless dir holds exactly the named files, which is how a temporary
// file left behind by a rewrite is proven gone.
func wantOnlyFiles(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	got := make([]string, 0, len(entries))
	for _, e := range entries {
		got = append(got, e.Name())
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("dir %s holds %v, want %v", dir, got, want)
	}
}

// captureLogs redirects the default slog logger to a buffer for the duration of the test,
// so a recovery warning is asserted rather than assumed. A spool opened without a logger
// falls back to slog.Default() as it logs, so it lands in the buffer too.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// pendingDroppedOnDisk returns the persisted drop counter, asserting it is a bare integer.
func pendingDroppedOnDisk(t *testing.T, dir string) int64 {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, spoolDroppedFile))
	if err != nil {
		t.Fatalf("read drop counter: %v", err)
	}
	text := strings.TrimSpace(string(raw))
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		t.Fatalf("drop counter holds %q, want a plain integer: %v", raw, err)
	}
	if bare := strconv.FormatInt(n, 10); text != bare {
		t.Errorf("drop counter holds %q, want a bare integer such as %q", raw, bare)
	}
	return n
}

// patchSpoolFS replaces the spool's filesystem seam for the duration of the test and restores it
// when the test ends, so a failure one case injects cannot reach another.
func patchSpoolFS(t *testing.T, patch func(fs *spoolFilesystem)) {
	t.Helper()
	prev := spoolFS
	next := prev
	patch(&next)
	spoolFS = next
	t.Cleanup(func() { spoolFS = prev })
}

// faultFile is a real records-file handle whose Read, Write, Truncate or Close answers with the
// failure the test configures. A healthy filesystem will not produce a short write, a write that
// reports an error after part of the payload landed, or a close that fails, so the spool's
// rollback and commit paths are driven through this handle instead.
type faultFile struct {
	*os.File
	// onWrite, when set, replaces the file's own Write. call counts from 1 and f is the real file
	// underneath, so a case can land part of the payload before failing.
	onWrite  func(call int, f *os.File, p []byte) (int, error)
	readErr  error
	truncErr error
	closeErr error
	writes   int
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.writes++
	if f.onWrite != nil {
		return f.onWrite(f.writes, f.File, p)
	}
	return f.File.Write(p)
}

func (f *faultFile) Read(p []byte) (int, error) {
	if f.readErr != nil {
		return 0, f.readErr
	}
	return f.File.Read(p)
}

func (f *faultFile) Truncate(size int64) error {
	if f.truncErr != nil {
		return f.truncErr
	}
	return f.File.Truncate(size)
}

func (f *faultFile) Close() error {
	if f.closeErr != nil {
		_ = f.File.Close() // the injected error is the one the spool has to see
		return f.closeErr
	}
	return f.File.Close()
}

// injectFaultFile patches the spool's filesystem seam so the next open of path yields a
// faultFile configured by configure. Later opens of the same path keep the os package's own
// handle, so a case can drive one failing operation and then check that the next one behaves
// normally.
func injectFaultFile(t *testing.T, path string, configure func(ff *faultFile)) {
	t.Helper()
	injected := false
	patchSpoolFS(t, func(fs *spoolFilesystem) {
		open := fs.openFile
		fs.openFile = func(name string, flag int, perm os.FileMode) (spoolFile, error) {
			f, err := open(name, flag, perm)
			if err != nil || injected || name != path {
				return f, err
			}
			injected = true
			real, ok := f.(*os.File)
			if !ok {
				t.Fatalf("opening %s produced %T, want *os.File", name, f)
			}
			ff := &faultFile{File: real}
			configure(ff)
			return ff, nil
		}
	})
}

// injectOpenFailure patches the spool's filesystem seam so opening path fails with err without
// reaching the filesystem. Unlike the cases that put a directory in a file's place, this produces
// an error that is not os.ErrNotExist — the one error the spool treats as "nothing there yet".
func injectOpenFailure(t *testing.T, path string, err error) {
	t.Helper()
	patchSpoolFS(t, func(fs *spoolFilesystem) {
		open := fs.openFile
		fs.openFile = func(name string, flag int, perm os.FileMode) (spoolFile, error) {
			if name == path {
				return nil, err
			}
			return open(name, flag, perm)
		}
	})
}

// TestSpoolAppendSizeAndLen checks that Size is the exact byte length of the records file —
// payloads plus one terminator each — and that Len and the file agree with it.
func TestSpoolAppendSizeAndLen(t *testing.T) {
	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 0)
	if sp.Len() != 0 || sp.Size() != 0 {
		t.Fatalf("fresh spool: Len = %d, Size = %d; want 0, 0", sp.Len(), sp.Size())
	}

	records := [][]byte{reportRecord(1), reportRecord(2), reportRecord(3)}
	for _, rec := range records {
		mustAppend(t, sp, rec)
	}

	if sp.Len() != len(records) {
		t.Errorf("Len = %d, want %d", sp.Len(), len(records))
	}
	wantSize := onDiskBytes(records...)
	if sp.Size() != wantSize {
		t.Errorf("Size = %d, want %d (each payload plus its terminator)", sp.Size(), wantSize)
	}
	if got := fileSize(t, filepath.Join(dir, spoolRecordsFile)); got != wantSize {
		t.Errorf("records file is %d bytes on disk, want %d as Size reports", got, wantSize)
	}
	if got, want := recordsFile(t, dir), joinRecords(records...); !bytes.Equal(got, want) {
		t.Errorf("records file = %q, want %q", got, want)
	}

	// A non-positive cap selects the documented default rather than leaving the spool
	// unbounded.
	for _, maxBytes := range []int64{0, -1} {
		if got := openSpoolAt(t, t.TempDir(), maxBytes).maxBytes; got != DefaultSpoolMaxBytes {
			t.Errorf("OpenSpool with maxBytes = %d used a %d byte cap, want DefaultSpoolMaxBytes (%d)",
				maxBytes, got, DefaultSpoolMaxBytes)
		}
	}
}

// TestSpoolCapDropsOldest checks that the cap is enforced by dropping the oldest whole
// records, that every drop is counted, and that a record too large for the cap is refused
// without disturbing what is already queued.
func TestSpoolCapDropsOldest(t *testing.T) {
	first, second, third := reportRecord(1), reportRecord(2), reportRecord(3)
	recordBytes := onDiskBytes(first)
	if onDiskBytes(second) != recordBytes || onDiskBytes(third) != recordBytes {
		t.Fatalf("test records must share a width: %d, %d, %d bytes", len(first), len(second), len(third))
	}

	// Room for exactly two records, so the third append has to drop one.
	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 2*recordBytes)
	mustAppend(t, sp, first)
	mustAppend(t, sp, second)
	mustAppend(t, sp, third)

	if sp.Len() != 2 {
		t.Errorf("Len = %d, want 2", sp.Len())
	}
	if sp.Size() > 2*recordBytes {
		t.Errorf("Size = %d, want at most the %d byte cap", sp.Size(), 2*recordBytes)
	}
	if sp.PendingDropped() != 1 {
		t.Errorf("PendingDropped = %d, want 1", sp.PendingDropped())
	}
	wantRecords(t, mustPeek(t, sp, 10), second, third)
	if got, want := recordsFile(t, dir), joinRecords(second, third); !bytes.Equal(got, want) {
		t.Errorf("records file = %q, want %q: the oldest record is the one dropped", got, want)
	}

	// A record that cannot fit even in an empty spool is refused, and the refusal changes
	// nothing about the queue.
	err := sp.Append(bytes.Repeat([]byte("x"), int(2*recordBytes)))
	if err == nil {
		t.Fatal("Append of a record larger than the cap succeeded, want an error")
	}
	if !strings.Contains(err.Error(), "cannot fit") {
		t.Errorf("Append error = %q, want it to say the record cannot fit the spool", err)
	}
	if sp.Len() != 2 || sp.Size() != 2*recordBytes || sp.PendingDropped() != 1 {
		t.Errorf("refused append changed the spool: Len = %d, Size = %d, PendingDropped = %d; want 2, %d, 1",
			sp.Len(), sp.Size(), sp.PendingDropped(), 2*recordBytes)
	}
	wantRecords(t, mustPeek(t, sp, 10), second, third)

	// Room for three records: a record that needs more room than one old record releases
	// has to displace as many whole records as it takes.
	dir2 := t.TempDir()
	recordCap := 3 * recordBytes
	sp2 := openSpoolAt(t, dir2, recordCap)
	mustAppend(t, sp2, first)
	mustAppend(t, sp2, second)
	wide := bytes.Repeat([]byte("y"), int(2*recordBytes)+3) // two records' room on disk, and a little more
	mustAppend(t, sp2, wide)

	if sp2.Len() != 1 {
		t.Errorf("after appending a wide record: Len = %d, want 1", sp2.Len())
	}
	if sp2.PendingDropped() != 2 {
		t.Errorf("after appending a wide record: PendingDropped = %d, want 2", sp2.PendingDropped())
	}
	if sp2.Size() != onDiskBytes(wide) || sp2.Size() > recordCap {
		t.Errorf("after appending a wide record: Size = %d, want %d within the %d byte cap",
			sp2.Size(), onDiskBytes(wide), recordCap)
	}
	wantRecords(t, mustPeek(t, sp2, 10), wide)
}

// TestSpoolDroppedAccountingAcrossReopen checks that the pending drop count is exact, is
// carried across a restart, and is subtracted exactly once per report that carries it.
func TestSpoolDroppedAccountingAcrossReopen(t *testing.T) {
	recordBytes := onDiskBytes(reportRecord(0))
	dir := t.TempDir()
	maxBytes := 2 * recordBytes
	sp := openSpoolAt(t, dir, maxBytes)

	// Two records fit; each of the three further appends displaces one.
	for i := 0; i < 5; i++ {
		mustAppend(t, sp, reportRecord(i))
	}
	if sp.PendingDropped() != 3 {
		t.Fatalf("PendingDropped = %d, want 3", sp.PendingDropped())
	}
	if got := pendingDroppedOnDisk(t, dir); got != 3 {
		t.Errorf("persisted drop counter = %d, want 3", got)
	}

	reopened := openSpoolAt(t, dir, maxBytes)
	if got := reopened.PendingDropped(); got != 3 {
		t.Errorf("PendingDropped after reopening = %d, want 3", got)
	}
	if got := reopened.Len(); got != 2 {
		t.Errorf("Len after reopening = %d, want 2", got)
	}
	wantRecords(t, mustPeek(t, reopened, 10), reportRecord(3), reportRecord(4))

	// A report that carried two of the three drops leaves one outstanding, across another
	// restart.
	if err := reopened.AckDropped(2); err != nil {
		t.Fatalf("AckDropped(2): %v", err)
	}
	if reopened.PendingDropped() != 1 {
		t.Errorf("PendingDropped after AckDropped(2) = %d, want 1", reopened.PendingDropped())
	}
	if got := pendingDroppedOnDisk(t, dir); got != 1 {
		t.Errorf("persisted drop counter after AckDropped(2) = %d, want 1", got)
	}
	if got := openSpoolAt(t, dir, maxBytes).PendingDropped(); got != 1 {
		t.Errorf("PendingDropped after reopening = %d, want 1", got)
	}

	// More drops acknowledged than outstanding floor at zero rather than going negative.
	clamped := openSpoolAt(t, dir, maxBytes)
	if err := clamped.AckDropped(99); err != nil {
		t.Fatalf("AckDropped(99): %v", err)
	}
	if clamped.PendingDropped() != 0 {
		t.Errorf("PendingDropped after AckDropped(99) = %d, want 0", clamped.PendingDropped())
	}
	if got := pendingDroppedOnDisk(t, dir); got != 0 {
		t.Errorf("persisted drop counter after AckDropped(99) = %d, want 0", got)
	}
	if got := openSpoolAt(t, dir, maxBytes).PendingDropped(); got != 0 {
		t.Errorf("PendingDropped after reopening = %d, want 0", got)
	}

	// A non-positive or already-claimed acknowledgement is a no-op, not a second subtraction.
	for _, n := range []int64{0, -5, 1} {
		if err := clamped.AckDropped(n); err != nil {
			t.Errorf("AckDropped(%d) with nothing outstanding: %v", n, err)
		}
		if got := clamped.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped after AckDropped(%d) = %d, want 0", n, got)
		}
	}
}

// TestSpoolClaimableDroppedClaimsEachRecordOnce checks the per-record claim accounting: a
// spool_dropped count a queued record carries stops being claimable by later payloads, an
// accepted record's claim is acknowledged once, and a claim returns to the claimable pool
// when its record leaves the spool unaccepted — refused permanently or pushed out by the
// cap. Without it a backlog of records each carrying a count would report the same drops
// once per accepted record.
func TestSpoolClaimableDroppedClaimsEachRecordOnce(t *testing.T) {
	// Every record has the same width, claim field included, so the cap holds a whole
	// number of records whatever they carry. Padding with spaces rather than zeros keeps
	// the numeric fields valid JSON.
	carrying := func(seq, drops int) []byte {
		return fmt.Appendf(nil, `{"sequence":%5d,"spool_dropped":%3d}`, seq, drops)
	}
	recordBytes := onDiskBytes(carrying(0, 0))
	dir := t.TempDir()
	maxBytes := 2 * recordBytes
	sp := openSpoolAt(t, dir, maxBytes) // holds two records

	want := func(label string, wantPending, wantClaimable int64) {
		t.Helper()
		if got := sp.PendingDropped(); got != wantPending {
			t.Errorf("%s: PendingDropped = %d, want %d", label, got, wantPending)
		}
		if got := sp.ClaimableDropped(); got != wantClaimable {
			t.Errorf("%s: ClaimableDropped = %d, want %d", label, got, wantClaimable)
		}
	}

	mustAppend(t, sp, carrying(1, 0))
	mustAppend(t, sp, carrying(2, 0))
	want("two records fill the spool", 0, 0)

	// The third append pushes a record out: one report dropped, one drop claimable.
	mustAppend(t, sp, carrying(3, 0))
	want("one record pushed out", 1, 1)

	// A payload that carries that drop claims it: the next payload has only the drop its
	// own append pushes out left to claim.
	mustAppend(t, sp, carrying(4, 1))
	want("a queued record carries one drop", 2, 1)
	mustAppend(t, sp, carrying(5, 1))
	want("two queued records carry one drop each", 3, 1)

	// The claims are derived from the records, so a restart keeps them.
	sp = openSpoolAt(t, dir, maxBytes)
	want("after reopening", 3, 1)
	wantRecords(t, mustPeek(t, sp, 10), carrying(4, 1), carrying(5, 1))

	// A record refused permanently leaves the spool without acknowledgement, so the drop
	// it carried is claimable again.
	mustAck(t, sp, 1)
	want("after the claimed record was refused", 3, 2)

	// A record accepted with its claim acknowledged consumes that drop once.
	mustAck(t, sp, 1)
	if err := sp.AckDropped(1); err != nil {
		t.Fatalf("AckDropped(1): %v", err)
	}
	want("after the claimed record was accepted", 2, 2)

	// A record pushed out by the cap releases its claim: the two drops it carried were
	// never accepted, and the record's own displacement adds one more.
	mustAppend(t, sp, carrying(6, 2))
	want("a record claims the two pending drops", 2, 0)
	mustAppend(t, sp, carrying(7, 0))
	want("the second record claims nothing further", 2, 0)
	mustAppend(t, sp, carrying(8, 0))
	want("the cap pushed out the record carrying two drops", 3, 3)
	wantRecords(t, mustPeek(t, sp, 10), carrying(7, 0), carrying(8, 0))

	// The released claims survive another restart.
	sp = openSpoolAt(t, dir, maxBytes)
	want("after reopening with released claims", 3, 3)

	// A claim that cannot be read as a non-negative count is no claim at all.
	mustAppend(t, sp, []byte(`{"sequence":9,"spool_dropped":-4}`))
	want("a negative claim is not counted", 4, 4)
}

// TestSpoolPeekAckDrainOrder checks that records come back oldest first, that Peek leaves
// them in place, that Ack removes exactly the oldest n, and that Drain removes what it
// returns.
func TestSpoolPeekAckDrainOrder(t *testing.T) {
	records := make([][]byte, 5)
	for i := range records {
		records[i] = reportRecord(i)
	}

	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 0)
	for _, rec := range records {
		mustAppend(t, sp, rec)
	}

	wantRecords(t, mustPeek(t, sp, 2), records[0], records[1])
	if sp.Len() != 5 {
		t.Errorf("Peek removed records: Len = %d, want 5", sp.Len())
	}
	if sp.Size() != onDiskBytes(records...) {
		t.Errorf("Peek changed Size to %d, want %d", sp.Size(), onDiskBytes(records...))
	}
	if got := mustPeek(t, sp, 0); len(got) != 0 {
		t.Errorf("Peek(0) = %q, want no records", got)
	}

	mustAck(t, sp, 2)
	wantRecords(t, mustPeek(t, sp, 10), records[2], records[3], records[4])
	if sp.Len() != 3 {
		t.Errorf("Len after Ack(2) = %d, want 3", sp.Len())
	}
	if sp.Size() != onDiskBytes(records[2:]...) {
		t.Errorf("Size after Ack(2) = %d, want %d", sp.Size(), onDiskBytes(records[2:]...))
	}
	for _, n := range []int{0, -1} {
		mustAck(t, sp, n)
		if sp.Len() != 3 {
			t.Errorf("Ack(%d) changed Len to %d, want 3", n, sp.Len())
		}
	}

	// Drain is the destructive variant: it returns the records it removes.
	drainDir := t.TempDir()
	draining := openSpoolAt(t, drainDir, 0)
	for _, rec := range records {
		mustAppend(t, draining, rec)
	}
	wantRecords(t, mustDrain(t, draining, 3), records[0], records[1], records[2])
	if draining.Len() != 2 {
		t.Errorf("Len after Drain(3) = %d, want 2", draining.Len())
	}
	wantRecords(t, mustPeek(t, draining, 10), records[3], records[4])
	if got, want := recordsFile(t, drainDir), joinRecords(records[3], records[4]); !bytes.Equal(got, want) {
		t.Errorf("records file after Drain(3) = %q, want %q", got, want)
	}

	// Ack beyond the queue empties it, and an empty spool stays empty without error.
	mustAck(t, draining, 99)
	if draining.Len() != 0 || draining.Size() != 0 {
		t.Errorf("after Ack(99): Len = %d, Size = %d; want 0, 0", draining.Len(), draining.Size())
	}
	if got := recordsFile(t, drainDir); len(got) != 0 {
		t.Errorf("records file after Ack(99) holds %q, want it empty", got)
	}
	if got := mustPeek(t, draining, 10); len(got) != 0 {
		t.Errorf("Peek on an empty spool = %q, want no records", got)
	}
	if got := mustDrain(t, draining, 5); len(got) != 0 {
		t.Errorf("Drain on an empty spool = %q, want no records", got)
	}
	mustAck(t, draining, 1)
}

// TestSpoolPartialLineRecovery checks that a record left without its terminator by a killed
// process is discarded on open, with every complete record before it untouched, and that
// the recovery says so in the log rather than failing.
func TestSpoolPartialLineRecovery(t *testing.T) {
	t.Run("torn tail", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		complete := [][]byte{reportRecord(1), reportRecord(2)}
		for _, rec := range complete {
			mustAppend(t, sp, rec)
		}

		// A process killed mid-append leaves the payload on disk without its terminator.
		path := filepath.Join(dir, spoolRecordsFile)
		existing, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read records file: %v", err)
		}
		torn := []byte(`{"sequence":0003,"truncated`)
		if err := os.WriteFile(path, append(existing, torn...), spoolFileMode); err != nil {
			t.Fatalf("write torn record: %v", err)
		}

		buf := captureLogs(t)
		reopened, err := OpenSpool(dir, 0, nil, "")
		if err != nil {
			t.Fatalf("OpenSpool after a torn append: %v", err)
		}
		if !strings.Contains(buf.String(), "torn") {
			t.Errorf("recovery logged %q, want a warning naming the torn append", buf.String())
		}
		if reopened.Len() != 2 {
			t.Errorf("Len = %d, want 2: the torn tail is not a record", reopened.Len())
		}
		if reopened.Size() != onDiskBytes(complete...) {
			t.Errorf("Size = %d, want %d", reopened.Size(), onDiskBytes(complete...))
		}
		wantRecords(t, mustPeek(t, reopened, 10), complete...)
		if got, want := recordsFile(t, dir), joinRecords(complete...); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q", got, want)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	})

	t.Run("single unterminated line", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, spoolRecordsFile)
		if err := os.WriteFile(path, []byte(`{"sequence":0001}`), spoolFileMode); err != nil {
			t.Fatalf("write unterminated record: %v", err)
		}

		buf := captureLogs(t)
		sp, err := OpenSpool(dir, 0, nil, "")
		if err != nil {
			t.Fatalf("OpenSpool on an unterminated line: %v", err)
		}
		if !strings.Contains(buf.String(), "torn") {
			t.Errorf("recovery logged %q, want a warning naming the torn append", buf.String())
		}
		if sp.Len() != 0 || sp.Size() != 0 {
			t.Errorf("Len = %d, Size = %d; want 0, 0 with everything truncated", sp.Len(), sp.Size())
		}
		if got := fileSize(t, path); got != 0 {
			t.Errorf("records file is %d bytes, want the unterminated line truncated away", got)
		}
		if got := mustPeek(t, sp, 10); len(got) != 0 {
			t.Errorf("Peek = %q, want no records", got)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	})
}

// TestSpoolCompactionLeavesNoResidue checks that Ack and Drain reclaim the removed records
// on disk and leave no temporary file behind.
func TestSpoolCompactionLeavesNoResidue(t *testing.T) {
	records := make([][]byte, 4)
	for i := range records {
		records[i] = reportRecord(i)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, spoolRecordsFile)
	sp := openSpoolAt(t, dir, 0)
	for _, rec := range records {
		mustAppend(t, sp, rec)
	}

	mustAck(t, sp, 1)
	wantOnlyFiles(t, dir, spoolRecordsFile)
	if got, want := fileSize(t, path), onDiskBytes(records[1:]...); got != want || got != sp.Size() {
		t.Errorf("records file is %d bytes after Ack(1), Size() = %d; want %d", got, sp.Size(), want)
	}
	if got, want := recordsFile(t, dir), joinRecords(records[1:]...); !bytes.Equal(got, want) {
		t.Errorf("records file = %q, want %q", got, want)
	}

	wantRecords(t, mustDrain(t, sp, 2), records[1], records[2])
	wantOnlyFiles(t, dir, spoolRecordsFile)
	if got, want := fileSize(t, path), onDiskBytes(records[3]); got != want || got != sp.Size() {
		t.Errorf("records file is %d bytes after Drain(2), Size() = %d; want %d", got, sp.Size(), want)
	}

	mustAck(t, sp, 99)
	wantOnlyFiles(t, dir, spoolRecordsFile)
	if got := fileSize(t, path); got != 0 || sp.Size() != 0 {
		t.Errorf("after Ack(99) the records file is %d bytes and Size() = %d; want 0, 0", got, sp.Size())
	}

	// A spool that dropped records holds the counter beside the records file and nothing
	// else: the rewrite that dropped them left no temporary file.
	dropDir := t.TempDir()
	recordBytes := onDiskBytes(records[0])
	dropping := openSpoolAt(t, dropDir, 2*recordBytes)
	for _, rec := range records[:3] {
		mustAppend(t, dropping, rec)
	}
	wantOnlyFiles(t, dropDir, spoolRecordsFile, spoolDroppedFile)
	if got, want := fileSize(t, filepath.Join(dropDir, spoolRecordsFile)), dropping.Size(); got != want {
		t.Errorf("records file is %d bytes after a dropping append, Size() = %d", got, want)
	}
}

// TestSpoolRejectsBadRecord checks that a record that cannot be stored as one line is
// refused before anything is written.
func TestSpoolRejectsBadRecord(t *testing.T) {
	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 0)
	kept := reportRecord(1)
	mustAppend(t, sp, kept)
	wantLen, wantSize := sp.Len(), sp.Size()

	cases := []struct {
		name string
		rec  []byte
		says string
	}{
		{name: "nil record", rec: nil, says: "empty"},
		{name: "empty record", rec: []byte{}, says: "empty"},
		{name: "record holding a newline", rec: fmt.Appendf(nil, "%s\n%s", reportRecord(2), reportRecord(3)), says: "newline"},
		{name: "record holding a carriage return", rec: append(reportRecord(2), '\r'), says: "carriage return"},
		{name: "record past the per-record limit", rec: bytes.Repeat([]byte("x"), maxRecordBytes+1), says: "per-record limit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := sp.Append(tc.rec)
			if err == nil {
				t.Fatalf("Append accepted a %d byte record, want an error", len(tc.rec))
			}
			if msg := err.Error(); !strings.Contains(msg, "spool append") || !strings.Contains(msg, tc.says) {
				t.Errorf("Append error = %q, want it to name the spool append and the %q rule", msg, tc.says)
			}
			if sp.Len() != wantLen || sp.Size() != wantSize {
				t.Errorf("rejected record changed the spool: Len = %d, Size = %d; want %d, %d",
					sp.Len(), sp.Size(), wantLen, wantSize)
			}
			if got := sp.PendingDropped(); got != 0 {
				t.Errorf("rejected record changed PendingDropped to %d, want 0", got)
			}
			wantRecords(t, mustPeek(t, sp, 10), kept)
			if got, want := recordsFile(t, dir), joinRecords(kept); !bytes.Equal(got, want) {
				t.Errorf("records file = %q, want %q", got, want)
			}
		})
	}
}

// TestSpoolRecoversInterruptedRewrite checks that a temporary file left by a killed rewrite
// is removed on open and that nothing in it becomes a queued record.
func TestSpoolRecoversInterruptedRewrite(t *testing.T) {
	dir := t.TempDir()
	records := [][]byte{reportRecord(1), reportRecord(2)}
	if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(records...), spoolFileMode); err != nil {
		t.Fatalf("write records file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, spoolRecordsTemp), joinRecords(reportRecord(9)), spoolFileMode); err != nil {
		t.Fatalf("write temporary records file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, spoolDroppedTemp), []byte("7"), spoolFileMode); err != nil {
		t.Fatalf("write temporary drop counter: %v", err)
	}

	buf := captureLogs(t)
	sp, err := OpenSpool(dir, 0, nil, "")
	if err != nil {
		t.Fatalf("OpenSpool after an interrupted rewrite: %v", err)
	}
	if !strings.Contains(buf.String(), "temporary file") {
		t.Errorf("open logged %q, want a warning naming the removed temporary file", buf.String())
	}
	wantOnlyFiles(t, dir, spoolRecordsFile)
	if sp.Len() != 2 {
		t.Errorf("Len = %d, want 2: a temporary file is uncommitted and is not a record", sp.Len())
	}
	wantRecords(t, mustPeek(t, sp, 10), records...)
	if got := sp.PendingDropped(); got != 0 {
		t.Errorf("PendingDropped = %d, want 0: a temporary counter carries no committed state", got)
	}
}

// spooledRecord is the shape concurrentRecord writes, used to parse a record back.
type spooledRecord struct {
	Writer   int    `json:"writer"`
	Sequence int    `json:"sequence"`
	Pad      string `json:"pad"`
}

// concurrentRecord builds the record writer w appends at position seq. The padding makes
// each record several hundred bytes, so a few hundred of them span the spool's read buffer.
func concurrentRecord(w, seq int) []byte {
	return fmt.Appendf(nil, `{"writer":%d,"sequence":%d,"pad":"%s"}`, w, seq, strings.Repeat("p", 300))
}

// TestSpoolConcurrentAppend checks that concurrent appends neither interleave nor lose a
// record, and that each writer's own records come back in the order it appended them.
func TestSpoolConcurrentAppend(t *testing.T) {
	const (
		writers   = 8
		perWriter = 25
	)
	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 0)

	errs := make([]error, writers)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for seq := 0; seq < perWriter; seq++ {
				if err := sp.Append(concurrentRecord(w, seq)); err != nil {
					errs[w] = fmt.Errorf("writer %d record %d: %w", w, seq, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	for w, err := range errs {
		if err != nil {
			t.Fatalf("concurrent append failed for writer %d: %v", w, err)
		}
	}

	total := writers * perWriter
	if got := sp.Len(); got != total {
		t.Fatalf("Len = %d, want %d", got, total)
	}
	if got := sp.PendingDropped(); got != 0 {
		t.Errorf("PendingDropped = %d, want 0: the cap was never in reach", got)
	}

	file := recordsFile(t, dir)
	if len(file) == 0 || file[len(file)-1] != '\n' {
		t.Fatal("records file does not end with a terminator, so the last append was torn")
	}
	if int64(len(file)) != sp.Size() {
		t.Errorf("records file is %d bytes, Size() = %d", len(file), sp.Size())
	}
	lines := bytes.Split(file[:len(file)-1], []byte{'\n'})
	if len(lines) != total {
		t.Fatalf("records file holds %d lines, want %d", len(lines), total)
	}
	for i, line := range lines {
		if len(line) == 0 {
			t.Fatalf("records file line %d is empty, so an append was torn", i)
		}
		var rec spooledRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("records file line %d = %q is not one whole record: %v", i, line, err)
		}
	}

	// Peek sees every record once, and a writer's records arrive in the order that writer
	// appended them, because the mutex holds a whole append.
	got := mustPeek(t, sp, total*2)
	if len(got) != total {
		t.Fatalf("Peek returned %d records, want %d", len(got), total)
	}
	next := make([]int, writers)
	for i, raw := range got {
		var rec spooledRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("record %d = %q does not parse: %v", i, raw, err)
		}
		if rec.Writer < 0 || rec.Writer >= writers {
			t.Fatalf("record %d names writer %d, want 0..%d", i, rec.Writer, writers-1)
		}
		if rec.Sequence != next[rec.Writer] {
			t.Fatalf("record %d from writer %d carries sequence %d, want %d: a writer's records must keep their order",
				i, rec.Writer, rec.Sequence, next[rec.Writer])
		}
		next[rec.Writer]++
		if want := concurrentRecord(rec.Writer, rec.Sequence); !bytes.Equal(raw, want) {
			t.Fatalf("record %d = %q, want %q byte for byte", i, raw, want)
		}
	}
	for w, n := range next {
		if n != perWriter {
			t.Errorf("writer %d contributed %d records, want %d", w, n, perWriter)
		}
	}
}

// TestSpoolCorruptDropCounter checks that a damaged drop counter is logged and treated as
// zero rather than stopping the agent from opening its spool.
func TestSpoolCorruptDropCounter(t *testing.T) {
	for _, content := range []string{"not-a-number", "-3", "3.5", "12x"} {
		t.Run(content, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, spoolDroppedFile), []byte(content), spoolFileMode); err != nil {
				t.Fatalf("write corrupt drop counter: %v", err)
			}

			buf := captureLogs(t)
			sp, err := OpenSpool(dir, 0, nil, "")
			if err != nil {
				t.Fatalf("OpenSpool with a corrupt drop counter (%q): %v", content, err)
			}
			if !strings.Contains(buf.String(), "drop counter") {
				t.Errorf("open logged %q, want a warning naming the drop counter", buf.String())
			}
			if got := sp.PendingDropped(); got != 0 {
				t.Errorf("PendingDropped = %d, want 0 for a corrupt counter", got)
			}

			// The spool keeps working, and its accounting restarts from zero.
			recordBytes := onDiskBytes(reportRecord(0))
			small := openSpoolAt(t, dir, 2*recordBytes)
			for i := 0; i < 3; i++ {
				mustAppend(t, small, reportRecord(i))
			}
			if got := small.PendingDropped(); got != 1 {
				t.Errorf("PendingDropped after one drop = %d, want 1", got)
			}
			if got := pendingDroppedOnDisk(t, dir); got != 1 {
				t.Errorf("persisted drop counter = %d, want 1", got)
			}
		})
	}
}

// TestSpoolRecoveryDiscardsUnreadableRecords checks that a blank line and a record past the
// per-record read limit are dropped from the file on open, with the limit counted as a
// dropped report.
func TestSpoolRecoveryDiscardsUnreadableRecords(t *testing.T) {
	t.Run("blank lines", func(t *testing.T) {
		dir := t.TempDir()
		complete := [][]byte{reportRecord(1), reportRecord(2)}
		content := append(joinRecords(complete[0]), "\n\n"...)
		content = append(content, joinRecords(complete[1])...)
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), content, spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}

		buf := captureLogs(t)
		sp, err := OpenSpool(dir, 0, nil, "")
		if err != nil {
			t.Fatalf("OpenSpool with blank lines: %v", err)
		}
		if !strings.Contains(buf.String(), "empty lines") {
			t.Errorf("open logged %q, want a warning naming the empty lines", buf.String())
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2: a blank line is not a record", got)
		}
		wantRecords(t, mustPeek(t, sp, 10), complete...)
		if got, want := recordsFile(t, dir), joinRecords(complete...); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q", got, want)
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0: a blank line is not a dropped report", got)
		}
	})

	t.Run("record past the read limit", func(t *testing.T) {
		dir := t.TempDir()
		complete := [][]byte{reportRecord(1), reportRecord(2)}
		huge := bytes.Repeat([]byte("x"), maxRecordBytes+1)
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(complete[0], huge, complete[1]), spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}

		buf := captureLogs(t)
		sp, err := OpenSpool(dir, 0, nil, "")
		if err != nil {
			t.Fatalf("OpenSpool with an oversized record: %v", err)
		}
		if !strings.Contains(buf.String(), "per-record read limit") {
			t.Errorf("open logged %q, want a warning naming the per-record read limit", buf.String())
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2", got)
		}
		wantRecords(t, mustPeek(t, sp, 10), complete...)
		if got, want := recordsFile(t, dir), joinRecords(complete...); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q", got, want)
		}
		if got := sp.Size(); got != onDiskBytes(complete...) {
			t.Errorf("Size = %d, want %d", got, onDiskBytes(complete...))
		}
		if got := sp.PendingDropped(); got != 1 {
			t.Errorf("PendingDropped = %d, want 1: an oversized record is a report dropped from the spool", got)
		}
		if got := pendingDroppedOnDisk(t, dir); got != 1 {
			t.Errorf("persisted drop counter = %d, want 1", got)
		}
	})

	t.Run("record past the read limit with a pending drop count", func(t *testing.T) {
		dir := t.TempDir()
		complete := [][]byte{reportRecord(1), reportRecord(2)}
		huge := bytes.Repeat([]byte("x"), maxRecordBytes+1)
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(complete[0], huge, complete[1]), spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}
		// A drop count the previous process left outstanding is still owed to the control
		// plane: the record recovery discards adds to it rather than replacing it.
		if err := os.WriteFile(filepath.Join(dir, spoolDroppedFile), []byte("4"), spoolFileMode); err != nil {
			t.Fatalf("write drop counter: %v", err)
		}

		buf := captureLogs(t)
		sp, err := OpenSpool(dir, 0, nil, "")
		if err != nil {
			t.Fatalf("OpenSpool with an oversized record and a pending drop count: %v", err)
		}
		if !strings.Contains(buf.String(), "per-record read limit") {
			t.Errorf("open logged %q, want a warning naming the per-record read limit", buf.String())
		}
		wantRecords(t, mustPeek(t, sp, 10), complete...)
		if got := sp.PendingDropped(); got != 5 {
			t.Errorf("PendingDropped = %d, want 5: the oversized record adds to the %d already pending", got, 4)
		}
		if got := pendingDroppedOnDisk(t, dir); got != 5 {
			t.Errorf("persisted drop counter = %d, want 5", got)
		}
	})
}

// TestSpoolOpenRejectsUnusableState checks that a state directory the spool cannot use is
// reported rather than turned into a spool that quietly loses reports.
func TestSpoolOpenRejectsUnusableState(t *testing.T) {
	if _, err := OpenSpool("", 0, nil, ""); err == nil {
		t.Error("OpenSpool with an empty directory succeeded, want an error")
	} else if !strings.Contains(err.Error(), "directory is required") {
		t.Errorf("OpenSpool(\"\") error = %q, want it to name the missing directory", err)
	}

	t.Run("path below a regular file", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "blocker")
		if err := os.WriteFile(blocker, nil, spoolFileMode); err != nil {
			t.Fatalf("write blocking file: %v", err)
		}
		if _, err := OpenSpool(filepath.Join(blocker, "state"), 0, nil, ""); err == nil {
			t.Error("OpenSpool below a regular file succeeded, want an error")
		}
	})

	t.Run("records path is a directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, spoolRecordsFile), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the records path: %v", err)
		}
		if _, err := OpenSpool(dir, 0, nil, ""); err == nil {
			t.Error("OpenSpool with a directory at the records path succeeded, want an error")
		}
	})

	t.Run("drop counter is a directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, spoolDroppedFile), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the drop counter path: %v", err)
		}
		if _, err := OpenSpool(dir, 0, nil, ""); err == nil {
			t.Error("OpenSpool with a directory at the drop counter path succeeded, want an error")
		}
	})

	t.Run("empty drop counter reads as zero", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, spoolDroppedFile), nil, spoolFileMode); err != nil {
			t.Fatalf("write empty drop counter: %v", err)
		}
		buf := captureLogs(t)
		sp := openSpoolAt(t, dir, 0)
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0 for an empty counter", got)
		}
		if strings.Contains(buf.String(), "drop counter") {
			t.Errorf("opening an empty counter logged %q, want no warning", buf.String())
		}
	})
}

// TestSpoolIOFailureIsReported checks that a filesystem refusing the spool's paths produces
// an error instead of silently claiming a record was queued or acknowledged. Each case puts
// a directory in place of a file the spool needs, which fails every read and write against
// that path without depending on file permissions.
func TestSpoolIOFailureIsReported(t *testing.T) {
	recordBytes := onDiskBytes(reportRecord(0))

	// prepare opens a spool at its cap holding two records, so a third append has to drop
	// one and therefore takes the rewrite path.
	prepare := func(t *testing.T) (string, *Spool) {
		t.Helper()
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 2*recordBytes)
		mustAppend(t, sp, reportRecord(0))
		mustAppend(t, sp, reportRecord(1))
		return dir, sp
	}
	replaceWithDir := func(t *testing.T, dir, name string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("remove %s: %v", name, err)
		}
		if err := os.Mkdir(path, spoolDirMode); err != nil {
			t.Fatalf("put a directory at %s: %v", name, err)
		}
	}

	t.Run("records file gone", func(t *testing.T) {
		dir, sp := prepare(t)
		if err := os.Remove(filepath.Join(dir, spoolRecordsFile)); err != nil {
			t.Fatalf("remove records file: %v", err)
		}
		if got := mustPeek(t, sp, 10); len(got) != 0 {
			t.Errorf("Peek with the records file gone = %q, want no records", got)
		}
	})

	t.Run("records path is a directory", func(t *testing.T) {
		dir, sp := prepare(t)
		replaceWithDir(t, dir, spoolRecordsFile)

		if _, err := sp.Peek(10); err == nil {
			t.Error("Peek succeeded with unreadable records, want an error")
		}
		if _, err := sp.Drain(1); err == nil {
			t.Error("Drain succeeded with unreadable records, want an error")
		}
		if err := sp.Append(reportRecord(2)); err == nil {
			t.Error("Append that had to drop a record succeeded with an unreadable records file, want an error")
		}
		if err := sp.Ack(1); err == nil {
			t.Error("Ack succeeded with an unreadable records file, want an error")
		}
		if err := sp.Ack(99); err == nil {
			t.Error("Ack past the end of the queue succeeded with an unreadable records file, want an error")
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("failed operations changed Len to %d, want 2", got)
		}
		if got := sp.Size(); got != 2*recordBytes {
			t.Errorf("failed operations changed Size to %d, want %d", got, 2*recordBytes)
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("failed operations changed PendingDropped to %d, want 0", got)
		}
	})

	t.Run("temporary records path is a directory", func(t *testing.T) {
		dir, sp := prepare(t)
		replaceWithDir(t, dir, spoolRecordsTemp)

		if err := sp.Ack(1); err == nil {
			t.Error("Ack succeeded with the temporary records path unusable, want an error")
		}
		if err := sp.Append(reportRecord(2)); err == nil {
			t.Error("Append that had to drop a record succeeded with the temporary records path unusable, want an error")
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("failed operations changed Len to %d, want 2", got)
		}
		wantRecords(t, mustPeek(t, sp, 10), reportRecord(0), reportRecord(1))
	})

	t.Run("temporary drop counter is a directory", func(t *testing.T) {
		dir, sp := prepare(t)
		mustAppend(t, sp, reportRecord(2)) // drops one, leaving the counter at 1
		if got := sp.PendingDropped(); got != 1 {
			t.Fatalf("PendingDropped = %d, want 1 before the counter path is broken", got)
		}
		replaceWithDir(t, dir, spoolDroppedTemp)

		if err := sp.AckDropped(1); err == nil {
			t.Error("AckDropped succeeded with the temporary counter path unusable, want an error")
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0: the decrement stands in memory for the next persist", got)
		}
	})

	t.Run("drop counter is a directory", func(t *testing.T) {
		dir, sp := prepare(t)
		replaceWithDir(t, dir, spoolDroppedFile)

		if err := sp.Append(reportRecord(2)); err == nil {
			t.Error("Append that dropped a record succeeded with the drop counter unusable, want an error")
		}
		// The rewrite that made room is already committed, so the queue stands at its cap
		// and the drop is counted in memory for the next persist to carry.
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2", got)
		}
		if got := sp.PendingDropped(); got != 1 {
			t.Errorf("PendingDropped = %d, want 1", got)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile, spoolDroppedFile)
	})
}

// TestSpoolAppendWriteFailuresRollBack checks the plain append path against the failures a full
// disk produces: a short write, a write that reports an error after part of the payload landed, a
// rollback that cannot truncate and a close that reports an error. Every line left in the file
// must be a whole record, so a partial line can never be glued to the next append.
func TestSpoolAppendWriteFailuresRollBack(t *testing.T) {
	first, second := reportRecord(1), reportRecord(2)
	writeErr := errors.New("injected write failure")

	t.Run("short write is rolled back", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		mustAppend(t, sp, first)
		wantSize := sp.Size()

		// A disk that fills up mid-record lets part of the line land and reports no error from
		// the write itself, so the spool has to notice the short count and undo it.
		injectFaultFile(t, filepath.Join(dir, spoolRecordsFile), func(ff *faultFile) {
			ff.onWrite = func(_ int, f *os.File, p []byte) (int, error) {
				return f.Write(p[:len(p)-1])
			}
		})

		err := sp.Append(second)
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("Append with a short write = %v, want it to wrap io.ErrShortWrite", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "write record") {
			t.Errorf("Append error = %q, want it to name the record write", msg)
		}
		if got, want := recordsFile(t, dir), joinRecords(first); !bytes.Equal(got, want) {
			t.Errorf("records file after a short write = %q, want %q: the partial line must be truncated away", got, want)
		}
		if got := sp.Len(); got != 1 {
			t.Errorf("Len after a short write = %d, want 1", got)
		}
		if got := sp.Size(); got != wantSize {
			t.Errorf("Size after a short write = %d, want %d", got, wantSize)
		}

		// The next append lands on a whole line rather than on the abandoned one.
		mustAppend(t, sp, second)
		if got, want := recordsFile(t, dir), joinRecords(first, second); !bytes.Equal(got, want) {
			t.Errorf("records file after the next append = %q, want %q", got, want)
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len after the next append = %d, want 2", got)
		}
	})

	t.Run("failed write is rolled back", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		mustAppend(t, sp, first)
		wantSize := sp.Size()

		// The payload is partly on disk when the write reports the error, so the rollback has to
		// truncate the file back to the size the queue had before the call.
		injectFaultFile(t, filepath.Join(dir, spoolRecordsFile), func(ff *faultFile) {
			ff.onWrite = func(_ int, f *os.File, p []byte) (int, error) {
				_, _ = f.Write(p[:len(p)/2])
				return 0, writeErr
			}
		})

		err := sp.Append(second)
		if !errors.Is(err, writeErr) {
			t.Fatalf("Append with a failing write = %v, want it to wrap the write error", err)
		}
		if msg := err.Error(); strings.Contains(msg, "rollback truncate") {
			t.Errorf("Append error = %q, want no rollback complaint when the truncate succeeded", msg)
		}
		if msg := err.Error(); !strings.Contains(msg, "write record") {
			t.Errorf("Append error = %q, want it to name the record write", msg)
		}
		if got, want := recordsFile(t, dir), joinRecords(first); !bytes.Equal(got, want) {
			t.Errorf("records file after a failed write = %q, want %q", got, want)
		}
		if got := sp.Len(); got != 1 {
			t.Errorf("Len after a failed write = %d, want 1", got)
		}
		if got := sp.Size(); got != wantSize {
			t.Errorf("Size after a failed write = %d, want %d", got, wantSize)
		}
	})

	t.Run("failed rollback truncate is reported", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		mustAppend(t, sp, first)
		wantSize := sp.Size()

		truncErr := errors.New("injected truncate failure")
		injectFaultFile(t, filepath.Join(dir, spoolRecordsFile), func(ff *faultFile) {
			ff.onWrite = func(_ int, f *os.File, p []byte) (int, error) {
				_, _ = f.Write(p[:len(p)/2])
				return 0, writeErr
			}
			ff.truncErr = truncErr
		})

		err := sp.Append(second)
		if !errors.Is(err, writeErr) {
			t.Fatalf("Append with a failed write and a failed rollback = %v, want it to wrap the write error", err)
		}
		// Both causes stay reachable: a caller checking for a full disk can tell
		// the write from the rollback that also failed.
		if !errors.Is(err, truncErr) {
			t.Fatalf("Append with a failed write and a failed rollback = %v, want it to wrap the truncate error %v", err, truncErr)
		}
		if msg := err.Error(); !strings.Contains(msg, "rollback truncate: injected truncate failure") {
			t.Errorf("Append error = %q, want it to name the rollback truncate and why it failed", msg)
		}
		// The queue reports only what it knows is whole, though the file keeps the partial bytes
		// the failed truncate could not remove: OpenSpool discards them on the next start.
		if got := sp.Len(); got != 1 {
			t.Errorf("Len = %d, want 1", got)
		}
		if got := sp.Size(); got != wantSize {
			t.Errorf("Size = %d, want %d", got, wantSize)
		}
		if got := fileSize(t, filepath.Join(dir, spoolRecordsFile)); got <= wantSize {
			t.Errorf("records file is %d bytes, want more than %d: the partial line is still there", got, wantSize)
		}
	})

	t.Run("close error is reported after the record lands", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		mustAppend(t, sp, first)
		closeErr := errors.New("injected close failure")

		injectFaultFile(t, filepath.Join(dir, spoolRecordsFile), func(ff *faultFile) {
			ff.closeErr = closeErr
		})

		err := sp.Append(second)
		if !errors.Is(err, closeErr) {
			t.Fatalf("Append with a failing close = %v, want it to wrap the close error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "close records") {
			t.Errorf("Append error = %q, want it to name the close", msg)
		}
		// The record was written before the close failed, so the queue counts it and the file
		// holds it: reporting the error does not un-write a whole line.
		if got, want := recordsFile(t, dir), joinRecords(first, second); !bytes.Equal(got, want) {
			t.Errorf("records file after a failing close = %q, want %q", got, want)
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2", got)
		}
		if got, want := sp.Size(), onDiskBytes(first, second); got != want {
			t.Errorf("Size = %d, want %d", got, want)
		}
	})
}

// TestSpoolCompactionFailureKeepsTheQueue checks that a rewrite which cannot write, close or
// rename its temporary file leaves the live records file and the queue's counters exactly as
// they were, with no temporary file behind, and reports the failure to the caller.
func TestSpoolCompactionFailureKeepsTheQueue(t *testing.T) {
	records := [][]byte{reportRecord(1), reportRecord(2), reportRecord(3)}
	writeErr := errors.New("injected temporary write failure")
	terminateErr := errors.New("injected terminator write failure")
	closeErr := errors.New("injected temporary close failure")
	renameErr := errors.New("injected rename failure")

	prepare := func(t *testing.T) (string, *Spool) {
		t.Helper()
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		for _, rec := range records {
			mustAppend(t, sp, rec)
		}
		return dir, sp
	}
	wantUntouched := func(t *testing.T, dir string, sp *Spool) {
		t.Helper()
		if got, want := recordsFile(t, dir), joinRecords(records...); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q: a failed rewrite must not touch the live records", got, want)
		}
		if got := sp.Len(); got != 3 {
			t.Errorf("Len = %d, want 3", got)
		}
		if got, want := sp.Size(), onDiskBytes(records...); got != want {
			t.Errorf("Size = %d, want %d", got, want)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	}

	t.Run("record write failure", func(t *testing.T) {
		dir, sp := prepare(t)
		injectFaultFile(t, filepath.Join(dir, spoolRecordsTemp), func(ff *faultFile) {
			ff.onWrite = func(_ int, _ *os.File, _ []byte) (int, error) { return 0, writeErr }
		})

		err := sp.Ack(1)
		if !errors.Is(err, writeErr) {
			t.Fatalf("Ack with a failing temporary write = %v, want it to wrap the write error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "write temporary record") {
			t.Errorf("Ack error = %q, want it to name the temporary record write", msg)
		}
		wantUntouched(t, dir, sp)
	})

	t.Run("terminator write failure", func(t *testing.T) {
		dir, sp := prepare(t)
		injectFaultFile(t, filepath.Join(dir, spoolRecordsTemp), func(ff *faultFile) {
			ff.onWrite = func(_ int, f *os.File, p []byte) (int, error) {
				if bytes.Equal(p, spoolNewline) {
					return 0, terminateErr
				}
				return f.Write(p)
			}
		})

		err := sp.Ack(1)
		if !errors.Is(err, terminateErr) {
			t.Fatalf("Ack with a failing terminator write = %v, want it to wrap the write error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "terminate temporary record") {
			t.Errorf("Ack error = %q, want it to name the terminator write", msg)
		}
		wantUntouched(t, dir, sp)
	})

	t.Run("close failure", func(t *testing.T) {
		dir, sp := prepare(t)
		injectFaultFile(t, filepath.Join(dir, spoolRecordsTemp), func(ff *faultFile) {
			ff.closeErr = closeErr
		})

		err := sp.Ack(1)
		if !errors.Is(err, closeErr) {
			t.Fatalf("Ack with a failing temporary close = %v, want it to wrap the close error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "close temporary records file") {
			t.Errorf("Ack error = %q, want it to name the temporary close", msg)
		}
		wantUntouched(t, dir, sp)
	})

	t.Run("rename failure", func(t *testing.T) {
		dir, sp := prepare(t)
		patchSpoolFS(t, func(fs *spoolFilesystem) {
			fs.rename = func(_, _ string) error { return renameErr }
		})

		err := sp.Ack(1)
		if !errors.Is(err, renameErr) {
			t.Fatalf("Ack with a failing rename = %v, want it to wrap the rename error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "rename temporary records file into place") {
			t.Errorf("Ack error = %q, want it to name the rename", msg)
		}
		wantUntouched(t, dir, sp)
	})
}

// TestSpoolDroppingAppendFailureKeepsTheQueue checks the cap-forced rewrite path: a temporary
// write failure while the surviving records are copied, one while the new record is written, and
// a commit that cannot rename. In every case the queue keeps the records it had, counts no drop
// and leaves no temporary file.
func TestSpoolDroppingAppendFailureKeepsTheQueue(t *testing.T) {
	records := [][]byte{reportRecord(1), reportRecord(2), reportRecord(3)}
	writeErr := errors.New("injected temporary write failure")
	renameErr := errors.New("injected rename failure")

	prepare := func(t *testing.T) (string, *Spool) {
		t.Helper()
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 2*onDiskBytes(records[0]))
		mustAppend(t, sp, records[0])
		mustAppend(t, sp, records[1])
		return dir, sp
	}
	wantUntouched := func(t *testing.T, dir string, sp *Spool) {
		t.Helper()
		if got, want := recordsFile(t, dir), joinRecords(records[0], records[1]); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q: a failed rewrite must not touch the live records", got, want)
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2", got)
		}
		if got, want := sp.Size(), onDiskBytes(records[0], records[1]); got != want {
			t.Errorf("Size = %d, want %d", got, want)
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0: no record was dropped", got)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	}

	t.Run("copy of the surviving record fails", func(t *testing.T) {
		dir, sp := prepare(t)
		injectFaultFile(t, filepath.Join(dir, spoolRecordsTemp), func(ff *faultFile) {
			ff.onWrite = func(_ int, _ *os.File, _ []byte) (int, error) { return 0, writeErr }
		})

		err := sp.Append(records[2])
		if !errors.Is(err, writeErr) {
			t.Fatalf("Append with a failing temporary write = %v, want it to wrap the write error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "write temporary record") {
			t.Errorf("Append error = %q, want it to name the temporary record write", msg)
		}
		wantUntouched(t, dir, sp)
	})

	t.Run("write of the new record fails", func(t *testing.T) {
		dir, sp := prepare(t)
		// The surviving record is copied with two writes (payload, terminator), so the third
		// write is the payload of the record the caller appended.
		injectFaultFile(t, filepath.Join(dir, spoolRecordsTemp), func(ff *faultFile) {
			ff.onWrite = func(call int, f *os.File, p []byte) (int, error) {
				if call == 3 {
					return 0, writeErr
				}
				return f.Write(p)
			}
		})

		err := sp.Append(records[2])
		if !errors.Is(err, writeErr) {
			t.Fatalf("Append with a failing write of the new record = %v, want it to wrap the write error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "write temporary record") {
			t.Errorf("Append error = %q, want it to name the temporary record write", msg)
		}
		wantUntouched(t, dir, sp)
	})

	t.Run("rename fails", func(t *testing.T) {
		dir, sp := prepare(t)
		patchSpoolFS(t, func(fs *spoolFilesystem) {
			fs.rename = func(_, _ string) error { return renameErr }
		})

		err := sp.Append(records[2])
		if !errors.Is(err, renameErr) {
			t.Fatalf("Append with a failing rename = %v, want it to wrap the rename error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "rename temporary records file into place") {
			t.Errorf("Append error = %q, want it to name the rename", msg)
		}
		wantUntouched(t, dir, sp)
	})
}

// TestSpoolOpenFailuresAreReported checks that an open the spool cannot perform is reported by
// Peek, Ack, Drain and Append alike, leaving the queue's counters untouched, whenever the error
// is not os.ErrNotExist — the one case the spool treats as an empty queue.
func TestSpoolOpenFailuresAreReported(t *testing.T) {
	openErr := errors.New("injected open failure")
	renameErr := errors.New("injected rename failure")
	records := [][]byte{reportRecord(1), reportRecord(2), reportRecord(3)}

	t.Run("Peek", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		for _, rec := range records {
			mustAppend(t, sp, rec)
		}
		injectOpenFailure(t, filepath.Join(dir, spoolRecordsFile), openErr)

		if _, err := sp.Peek(10); !errors.Is(err, openErr) {
			t.Errorf("Peek = %v, want it to wrap the open error", err)
		} else if msg := err.Error(); !strings.Contains(msg, "spool peek: open records") {
			t.Errorf("Peek error = %q, want it to name the open", msg)
		}
	})

	t.Run("Append with room to spare", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		mustAppend(t, sp, records[0])
		wantSize := sp.Size()
		injectOpenFailure(t, filepath.Join(dir, spoolRecordsFile), openErr)

		err := sp.Append(records[1])
		if !errors.Is(err, openErr) {
			t.Fatalf("Append with an unopenable records file = %v, want it to wrap the open error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "spool append: open records") {
			t.Errorf("Append error = %q, want it to name the open", msg)
		}
		if got := sp.Len(); got != 1 {
			t.Errorf("Len = %d, want 1", got)
		}
		if got := sp.Size(); got != wantSize {
			t.Errorf("Size = %d, want %d", got, wantSize)
		}
	})

	t.Run("Ack", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		for _, rec := range records {
			mustAppend(t, sp, rec)
		}
		injectOpenFailure(t, filepath.Join(dir, spoolRecordsFile), openErr)

		err := sp.Ack(1)
		if !errors.Is(err, openErr) {
			t.Fatalf("Ack with an unopenable records file = %v, want it to wrap the open error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "spool ack: open records") {
			t.Errorf("Ack error = %q, want it to name the open", msg)
		}
		if got := sp.Len(); got != 3 {
			t.Errorf("Len = %d, want 3", got)
		}
	})

	t.Run("Drain", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		for _, rec := range records {
			mustAppend(t, sp, rec)
		}
		// Peek succeeds and the acknowledgement then cannot replace the records file, which is the
		// one path where Drain has returned records and may not report them as delivered.
		patchSpoolFS(t, func(fs *spoolFilesystem) {
			fs.rename = func(_, _ string) error { return renameErr }
		})

		got, err := sp.Drain(1)
		if !errors.Is(err, renameErr) {
			t.Fatalf("Drain with a failing acknowledgement = %v, want it to wrap the rename error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "spool drain: spool ack: rename temporary records file into place") {
			t.Errorf("Drain error = %q, want it to name the failed acknowledgement", msg)
		}
		if len(got) != 0 {
			t.Errorf("Drain returned %q beside an error, want no records", got)
		}
		if got, want := recordsFile(t, dir), joinRecords(records...); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q", got, want)
		}
		if got := sp.Len(); got != 3 {
			t.Errorf("Len = %d, want 3", got)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	})

	t.Run("Append that has to drop", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 2*onDiskBytes(records[0]))
		mustAppend(t, sp, records[0])
		mustAppend(t, sp, records[1])
		injectOpenFailure(t, filepath.Join(dir, spoolRecordsFile), openErr)

		err := sp.Append(records[2])
		if !errors.Is(err, openErr) {
			t.Fatalf("Append that had to drop with an unopenable records file = %v, want it to wrap the open error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "spool append: open records") {
			t.Errorf("Append error = %q, want it to name the open", msg)
		}
		if got := sp.Len(); got != 2 {
			t.Errorf("Len = %d, want 2", got)
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0", got)
		}
	})
}

// TestSpoolOpenReportsRecoveryFailures checks that a records file which cannot be scanned or
// compacted, and a drop count that cannot be persisted after recovery discarded an oversized
// record, each fail the open with an error naming the recovery step rather than leaving the agent
// running on a half-repaired spool.
func TestSpoolOpenReportsRecoveryFailures(t *testing.T) {
	t.Run("scan failure", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(reportRecord(1)), spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}
		readErr := errors.New("injected read failure")
		injectFaultFile(t, filepath.Join(dir, spoolRecordsFile), func(ff *faultFile) {
			ff.readErr = readErr
		})

		_, err := OpenSpool(dir, 0, nil, "")
		if !errors.Is(err, readErr) {
			t.Fatalf("OpenSpool with an unreadable records file = %v, want it to wrap the read error", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "spool open: scan records") {
			t.Errorf("OpenSpool error = %q, want it to name the record scan", msg)
		}
	})

	t.Run("compaction failure", func(t *testing.T) {
		dir := t.TempDir()
		// One whole record and a torn tail: recovery has to compact the file, which is what the
		// unusable temporary path below prevents.
		torn := append(joinRecords(reportRecord(1)), []byte(`{"sequence":0002`)...)
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), torn, spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}
		// A temporary file that cannot be removed — a non-empty directory in its place — makes
		// both the stale-temp cleanup and the compaction unable to proceed.
		tempDir := filepath.Join(dir, spoolRecordsTemp)
		if err := os.MkdirAll(filepath.Join(tempDir, "nested"), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the temporary records path: %v", err)
		}

		buf := captureLogs(t)
		_, err := OpenSpool(dir, 0, nil, "")
		if err == nil || !strings.Contains(err.Error(), "spool open: compact records") {
			t.Fatalf("OpenSpool with a torn tail and an unusable temporary path = %v, want it to name the compaction", err)
		}
		if !strings.Contains(buf.String(), "could not remove a temporary file") {
			t.Errorf("open logged %q, want a warning that the stale temporary file could not be removed", buf.String())
		}
	})

	t.Run("drop counter persist failure", func(t *testing.T) {
		dir := t.TempDir()
		huge := bytes.Repeat([]byte("x"), maxRecordBytes+1)
		if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(huge, reportRecord(1)), spoolFileMode); err != nil {
			t.Fatalf("write records file: %v", err)
		}
		// A non-empty directory in place of the temporary counter keeps the stale-temp cleanup
		// from removing it and makes the persist of the drop count fail.
		if err := os.MkdirAll(filepath.Join(dir, spoolDroppedTemp, "nested"), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the temporary drop counter path: %v", err)
		}

		_, err := OpenSpool(dir, 0, nil, "")
		if err == nil || !strings.Contains(err.Error(), "write drop counter") {
			t.Fatalf("OpenSpool with an unpersistable drop count = %v, want it to name the drop counter", err)
		}
		if !strings.Contains(err.Error(), "spool open: ") {
			t.Errorf("OpenSpool error = %q, want it to name the spool open", err)
		}
	})
}

// TestSpoolDropCounterCleanupFailureIsReported checks that when the drop counter cannot be
// replaced and the temporary file cannot be removed either, the error names both failures, the
// decrement stands in memory for the next persist, and the counter on disk keeps the value the
// previous process committed.
func TestSpoolDropCounterCleanupFailureIsReported(t *testing.T) {
	recordBytes := onDiskBytes(reportRecord(0))
	dir := t.TempDir()
	sp := openSpoolAt(t, dir, 2*recordBytes)
	for i := 0; i < 3; i++ {
		mustAppend(t, sp, reportRecord(i)) // the third append drops the oldest
	}
	if got := pendingDroppedOnDisk(t, dir); got != 1 {
		t.Fatalf("persisted drop counter = %d, want 1 before the counter is broken", got)
	}

	renameErr := errors.New("injected rename failure")
	removeErr := errors.New("injected remove failure")
	tmp := filepath.Join(dir, spoolDroppedTemp)
	patchSpoolFS(t, func(fs *spoolFilesystem) {
		fs.rename = func(_, _ string) error { return renameErr }
		remove := fs.remove
		fs.remove = func(name string) error {
			if name == tmp {
				return removeErr
			}
			return remove(name)
		}
	})

	err := sp.AckDropped(1)
	if !errors.Is(err, renameErr) {
		t.Fatalf("AckDropped with an unreplaceable counter = %v, want it to wrap the rename error", err)
	}
	// The cleanup failure is wrapped too, so a caller can tell a leftover
	// temporary file from the failed replace beside it.
	if !errors.Is(err, removeErr) {
		t.Fatalf("AckDropped with an unreplaceable counter = %v, want it to wrap the cleanup error %v", err, removeErr)
	}
	if msg := err.Error(); !strings.Contains(msg, "replace drop counter") || !strings.Contains(msg, "cleanup: "+removeErr.Error()) {
		t.Errorf("AckDropped error = %q, want it to name the replace and the failed cleanup", msg)
	}
	if got := sp.PendingDropped(); got != 0 {
		t.Errorf("PendingDropped = %d, want 0: the decrement stands in memory for the next persist", got)
	}
	if got := pendingDroppedOnDisk(t, dir); got != 1 {
		t.Errorf("persisted drop counter = %d, want the committed 1 the failed rename never replaced", got)
	}
}

// TestStreamRecordsReportsCallbackError checks that an error from the callback stops the scan and
// reaches the caller rather than being read as the end of the file.
func TestStreamRecordsReportsCallbackError(t *testing.T) {
	stop := errors.New("injected callback failure")
	var seen []string
	stats, err := streamRecords(strings.NewReader("one\ntwo\nthree\n"), func(line []byte) (bool, error) {
		seen = append(seen, string(line))
		if len(seen) == 2 {
			return false, stop
		}
		return true, nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("streamRecords with a failing callback = %v, want it to wrap the callback error", err)
	}
	if want := []string{"one", "two"}; !slices.Equal(seen, want) {
		t.Errorf("callback saw %q, want %q: the scan stops at the record that failed", seen, want)
	}
	if stats != (streamStats{}) {
		t.Errorf("streamStats = %+v, want none found: no blank, torn or oversized record came before the failure", stats)
	}
}

// TestSpoolRewriteWithoutRecordsFile checks the rewrite path when the records file has gone
// missing underneath a spool that still counts records: the queue is rebuilt from an empty file
// rather than failing, so what the spool reports matches what the next start will read.
func TestSpoolRewriteWithoutRecordsFile(t *testing.T) {
	records := [][]byte{reportRecord(1), reportRecord(2), reportRecord(3)}

	t.Run("Ack", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 0)
		for _, rec := range records {
			mustAppend(t, sp, rec)
		}
		if err := os.Remove(filepath.Join(dir, spoolRecordsFile)); err != nil {
			t.Fatalf("remove records file: %v", err)
		}

		mustAck(t, sp, 1)
		if got := sp.Len(); got != 0 {
			t.Errorf("Len after acking over a vanished records file = %d, want 0", got)
		}
		if got := sp.Size(); got != 0 {
			t.Errorf("Size = %d, want 0", got)
		}
		if got := fileSize(t, filepath.Join(dir, spoolRecordsFile)); got != 0 {
			t.Errorf("records file is %d bytes, want the empty file the rewrite put in its place", got)
		}
		wantOnlyFiles(t, dir, spoolRecordsFile)
	})

	t.Run("Append that has to drop", func(t *testing.T) {
		dir := t.TempDir()
		sp := openSpoolAt(t, dir, 2*onDiskBytes(records[0]))
		mustAppend(t, sp, records[0])
		mustAppend(t, sp, records[1])
		if err := os.Remove(filepath.Join(dir, spoolRecordsFile)); err != nil {
			t.Fatalf("remove records file: %v", err)
		}

		mustAppend(t, sp, records[2])
		if got := sp.Len(); got != 1 {
			t.Errorf("Len = %d, want 1: the vanished records are gone and the new one stands", got)
		}
		if got, want := sp.Size(), onDiskBytes(records[2]); got != want {
			t.Errorf("Size = %d, want %d", got, want)
		}
		if got := sp.PendingDropped(); got != 0 {
			t.Errorf("PendingDropped = %d, want 0: nothing was read, so nothing was dropped", got)
		}
		if got, want := recordsFile(t, dir), joinRecords(records[2]); !bytes.Equal(got, want) {
			t.Errorf("records file = %q, want %q", got, want)
		}
	})
}

// spoolLogRecord is one record a JSON handler wrote for the spool, decoded the way a log
// collector reads it: the level and message as the agent's log contract names them, plus the
// attributes the cap drop carries.
type spoolLogRecord struct {
	Level          string `json:"level"`
	Msg            string `json:"msg"`
	RecordsDropped int    `json:"records_dropped"`
	MaxBytes       int64  `json:"max_bytes"`
}

// TestSpoolLogsThroughTheLoggerItWasGiven checks the spool's log seam: a spool opened with a
// logger writes its warnings through that logger — the agent's JSON handler on stderr — and
// leaves the package-level default untouched. The caller's handler is what makes the agent's log
// JSON and what --log-level governs, so a record that bypassed it would reach the journal in Go's
// text format at a level the operator did not choose (docs/agent.md: "Logs are JSON on stderr",
// AAP §0.14.1).
func TestSpoolLogsThroughTheLoggerItWasGiven(t *testing.T) {
	var injected bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&injected, &slog.HandlerOptions{Level: slog.LevelDebug}))
	defaults := captureLogs(t)

	recordBytes := onDiskBytes(reportRecord(0))
	sp, err := OpenSpool(t.TempDir(), 2*recordBytes, logger, "")
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	for i := 0; i < 3; i++ {
		mustAppend(t, sp, reportRecord(i))
	}

	if got := defaults.String(); got != "" {
		t.Errorf("the package default logger received %q, want nothing: the spool logs through the logger it was given", got)
	}
	if got := sp.PendingDropped(); got != 1 {
		t.Errorf("PendingDropped = %d, want 1: the cap drop still happened", got)
	}
	var record spoolLogRecord
	if err := json.Unmarshal(injected.Bytes(), &record); err != nil {
		t.Fatalf("the spool's log record is not one JSON object (%q): %v", injected.String(), err)
	}
	if record.Level != "WARN" {
		t.Errorf("record level = %q, want WARN", record.Level)
	}
	if want := "spool: dropped the oldest reports to stay within the spool cap"; record.Msg != want {
		t.Errorf("record msg = %q, want %q", record.Msg, want)
	}
	if record.RecordsDropped != 1 || record.MaxBytes != 2*recordBytes {
		t.Errorf("record = %+v, want one record dropped at a cap of %d bytes", record, 2*recordBytes)
	}
}

// TestSpoolWarningsObeyTheInjectedLogLevel checks that the level the agent configured reaches
// the spool's records: a JSON handler set to error suppresses the WARN the spool emits, and the
// spool still does the work that warning describes.
func TestSpoolWarningsObeyTheInjectedLogLevel(t *testing.T) {
	var injected bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&injected, &slog.HandlerOptions{Level: slog.LevelError}))
	defaults := captureLogs(t)

	recordBytes := onDiskBytes(reportRecord(0))
	dir := t.TempDir()
	sp, err := OpenSpool(dir, 2*recordBytes, logger, "")
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	for i := 0; i < 3; i++ {
		mustAppend(t, sp, reportRecord(i))
	}

	if got := injected.String(); got != "" {
		t.Errorf("a handler at error level logged %q, want the WARN suppressed", got)
	}
	if got := defaults.String(); got != "" {
		t.Errorf("the package default logger received %q, want nothing", got)
	}
	if got := sp.PendingDropped(); got != 1 {
		t.Errorf("PendingDropped = %d, want 1: suppressing the record does not suppress the drop", got)
	}
	if got, want := recordsFile(t, dir), joinRecords(reportRecord(1), reportRecord(2)); !bytes.Equal(got, want) {
		t.Errorf("records file = %q, want %q", got, want)
	}
}

// TestSpoolFallsBackToTheDefaultLoggerWhenNoneIsGiven checks the nil-logger fallback: a spool
// opened without a logger logs through slog.Default(), so a caller that installed its handler
// with slog.SetDefault still receives the spool's warnings rather than losing them.
func TestSpoolFallsBackToTheDefaultLoggerWhenNoneIsGiven(t *testing.T) {
	defaults := captureLogs(t)

	recordBytes := onDiskBytes(reportRecord(0))
	sp, err := OpenSpool(t.TempDir(), 2*recordBytes, nil, "")
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	if sp.log() != slog.Default() {
		t.Errorf("log did not fall back to slog.Default()")
	}
	for i := 0; i < 3; i++ {
		mustAppend(t, sp, reportRecord(i))
	}

	if got := defaults.String(); !strings.Contains(got, "dropped the oldest reports to stay within the spool cap") {
		t.Errorf("the default logger received %q, want the spool's warning about the spool cap", got)
	}
}

// TestSpoolWarningsScrubTheToken checks the six warnings a spool can write about a file under
// its directory. The directory sits under the state directory, whose path can carry the agent
// token, so every path attribute takes RedactToken and the error attribute that quotes the
// path takes SafeErrorText: the token, and any 16-character prefix of it, reaches neither the
// record nor the raw log output (AAP §0.14.1: agent logs are always safe to paste).
func TestSpoolWarningsScrubTheToken(t *testing.T) {
	const token = "agent-token-must-not-leak-7f3a9c1e"

	cases := []struct {
		name string
		// prepare places in dir whatever the warning needs there.
		prepare func(t *testing.T, dir string)
		// wantMsg is the warning the prepared directory owes on open.
		wantMsg string
		// errorNamesPath is true when the record's error attribute quotes the
		// token-bearing path, so it must be scrubbed and bounded as well.
		errorNamesPath bool
	}{
		{
			name: "torn tail",
			prepare: func(t *testing.T, dir string) {
				torn := append(joinRecords(reportRecord(1)), []byte(`{"sequence":0002`)...)
				if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), torn, spoolFileMode); err != nil {
					t.Fatalf("write the torn records file: %v", err)
				}
			},
			wantMsg: "spool: discarded a report torn by an interrupted append",
		},
		{
			name: "blank line",
			prepare: func(t *testing.T, dir string) {
				blank := joinRecords(reportRecord(1), nil)
				if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), blank, spoolFileMode); err != nil {
					t.Fatalf("write the records file with a blank line: %v", err)
				}
			},
			wantMsg: "spool: discarded empty lines in the records file",
		},
		{
			name: "oversized record",
			prepare: func(t *testing.T, dir string) {
				oversized := bytes.Repeat([]byte("x"), maxRecordBytes+1)
				if err := os.WriteFile(filepath.Join(dir, spoolRecordsFile), joinRecords(oversized), spoolFileMode); err != nil {
					t.Fatalf("write the oversized records file: %v", err)
				}
			},
			wantMsg: "spool: discarded records over the per-record read limit",
		},
		{
			name: "unreadable drop counter",
			prepare: func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, spoolDroppedFile), []byte("not-a-number\n"), spoolFileMode); err != nil {
					t.Fatalf("write the unreadable drop counter: %v", err)
				}
			},
			wantMsg: "spool: drop counter is unreadable, treating it as zero",
		},
		{
			// An empty directory in the temporary file's place is removed by os.Remove, which
			// succeeds and is reported.
			name: "removed temporary file",
			prepare: func(t *testing.T, dir string) {
				if err := os.Mkdir(filepath.Join(dir, spoolDroppedTemp), spoolDirMode); err != nil {
					t.Fatalf("put a directory at the temporary drop counter path: %v", err)
				}
			},
			wantMsg: "spool: removed a temporary file left by an interrupted rewrite",
		},
		{
			// A non-empty directory in the temporary file's place makes os.Remove fail with
			// "directory not empty", whose message quotes the token-bearing path.
			name: "failed temporary removal",
			prepare: func(t *testing.T, dir string) {
				if err := os.MkdirAll(filepath.Join(dir, spoolRecordsTemp, "nested"), spoolDirMode); err != nil {
					t.Fatalf("put a non-empty directory at the temporary records path: %v", err)
				}
			},
			wantMsg:        "spool: could not remove a temporary file",
			errorNamesPath: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), token)
			if err := os.MkdirAll(dir, spoolDirMode); err != nil {
				t.Fatalf("create the token-bearing spool directory: %v", err)
			}
			tc.prepare(t, dir)

			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			if _, err := OpenSpool(dir, 0, logger, token); err != nil {
				t.Fatalf("OpenSpool: %v", err)
			}

			out := buf.String()
			if strings.Contains(out, token) {
				t.Fatalf("the agent token reached a spool log record: %s", out)
			}
			if strings.Contains(out, token[:16]) {
				t.Fatalf("a prefix of the agent token reached a spool log record: %s", out)
			}

			var record map[string]any
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				if line == "" {
					continue
				}
				var parsed map[string]any
				if err := json.Unmarshal([]byte(line), &parsed); err != nil {
					t.Fatalf("the spool log line is not a JSON record: %v: %s", err, line)
				}
				if parsed["msg"] == tc.wantMsg {
					record = parsed
				}
			}
			if record == nil {
				t.Fatalf("no %q record was logged: %s", tc.wantMsg, out)
			}

			path, ok := record["path"].(string)
			if !ok {
				t.Fatalf("the %q record carries no path attribute: %v", tc.wantMsg, record)
			}
			if !strings.Contains(path, "[redacted]") {
				t.Errorf("the path attribute was not redacted: %q", path)
			}
			if strings.Contains(path, token) {
				t.Errorf("the path attribute carries the agent token: %q", path)
			}
			if tc.errorNamesPath {
				errValue, ok := record["error"].(string)
				if !ok {
					t.Fatalf("the %q record carries no error attribute: %v", tc.wantMsg, record)
				}
				if !strings.Contains(errValue, "[redacted]") {
					t.Errorf("the error attribute was not redacted: %q", errValue)
				}
				if strings.Contains(errValue, token) {
					t.Errorf("the error attribute carries the agent token: %q", errValue)
				}
				if len(errValue) > maxErrorCauseBytes+len("...") {
					t.Errorf("the logged error attribute is %d bytes, want at most %d: %q",
						len(errValue), maxErrorCauseBytes+len("..."), errValue)
				}
			}
		})
	}
}
