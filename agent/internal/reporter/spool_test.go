package reporter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// openSpoolAt opens the spool kept in dir, failing the test if it cannot.
func openSpoolAt(t *testing.T, dir string, maxBytes int64) *Spool {
	t.Helper()
	sp, err := OpenSpool(dir, maxBytes)
	if err != nil {
		t.Fatalf("OpenSpool(%q, %d): %v", dir, maxBytes, err)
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
// so a recovery warning is asserted rather than assumed.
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
		reopened, err := OpenSpool(dir, 0)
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
		sp, err := OpenSpool(dir, 0)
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
	sp, err := OpenSpool(dir, 0)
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
			sp, err := OpenSpool(dir, 0)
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
		sp, err := OpenSpool(dir, 0)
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
		sp, err := OpenSpool(dir, 0)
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
		sp, err := OpenSpool(dir, 0)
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
	if _, err := OpenSpool("", 0); err == nil {
		t.Error("OpenSpool with an empty directory succeeded, want an error")
	} else if !strings.Contains(err.Error(), "directory is required") {
		t.Errorf("OpenSpool(\"\") error = %q, want it to name the missing directory", err)
	}

	t.Run("path below a regular file", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "blocker")
		if err := os.WriteFile(blocker, nil, spoolFileMode); err != nil {
			t.Fatalf("write blocking file: %v", err)
		}
		if _, err := OpenSpool(filepath.Join(blocker, "state"), 0); err == nil {
			t.Error("OpenSpool below a regular file succeeded, want an error")
		}
	})

	t.Run("records path is a directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, spoolRecordsFile), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the records path: %v", err)
		}
		if _, err := OpenSpool(dir, 0); err == nil {
			t.Error("OpenSpool with a directory at the records path succeeded, want an error")
		}
	})

	t.Run("drop counter is a directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, spoolDroppedFile), spoolDirMode); err != nil {
			t.Fatalf("put a directory at the drop counter path: %v", err)
		}
		if _, err := OpenSpool(dir, 0); err == nil {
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
