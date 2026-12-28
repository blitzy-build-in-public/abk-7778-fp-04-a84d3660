package channel

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
)

// envelopeKeys returns the sorted top-level keys of a marshalled frame, so each
// key-set assertion states the whole envelope rather than a subset of it.
func envelopeKeys(t *testing.T, raw []byte) []string {
	t.Helper()

	var wire map[string]json.RawMessage
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("unmarshal frame %s: %v", raw, err)
	}
	return slices.Sorted(maps.Keys(wire))
}

// TestFrameRoundTrip encodes a frame with every envelope field populated and
// decodes it again: the six fields survive unchanged, and the error travels as
// its code with the message left on the host.
func TestFrameRoundTrip(t *testing.T) {
	t.Parallel()

	original := Frame{
		ID:       "01JQ8Z3M6T9V2B4N7R1C5X8D0F",
		Type:     TypeResponse,
		StreamID: "stream-7",
		Seq:      3,
		Payload:  json.RawMessage(`{"ok":true}`),
		Error:    &FrameError{Code: CodeBusy, Message: "the host is busy right now"},
	}

	raw, err := Encode(original)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if strings.Contains(string(raw), "busy right now") {
		t.Errorf("encoded frame = %s, want the error message to stay on the host", raw)
	}

	decoded, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("decoded ID = %q, want %q", decoded.ID, original.ID)
	}
	if decoded.Type != original.Type {
		t.Errorf("decoded Type = %q, want %q", decoded.Type, original.Type)
	}
	if decoded.StreamID != original.StreamID {
		t.Errorf("decoded StreamID = %q, want %q", decoded.StreamID, original.StreamID)
	}
	if decoded.Seq != original.Seq {
		t.Errorf("decoded Seq = %d, want %d", decoded.Seq, original.Seq)
	}
	if string(decoded.Payload) != string(original.Payload) {
		t.Errorf("decoded Payload = %s, want %s", decoded.Payload, original.Payload)
	}
	if decoded.Error == nil || decoded.Error.Code != CodeBusy {
		t.Fatalf("decoded Error = %+v, want code %q", decoded.Error, CodeBusy)
	}
	if decoded.Error.Message != "" {
		t.Errorf("decoded Error.Message = %q, want empty: only the code travels", decoded.Error.Message)
	}
}

// TestFrameErrorMarshalsToTheCodeStringOnly pins the wire shape of the error
// field: the control plane's envelope declares it as the code string, so neither
// a standalone FrameError nor one inside a frame may carry the message.
func TestFrameErrorMarshalsToTheCodeStringOnly(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(FrameError{Code: CodeTimeout, Message: "the probe timed out after 2s"})
	if err != nil {
		t.Fatalf("marshal FrameError: %v", err)
	}
	if got, want := string(raw), `"timeout"`; got != want {
		t.Errorf("marshalled FrameError = %s, want %s", got, want)
	}

	frame, err := Encode(Frame{
		Type:     TypeStreamError,
		StreamID: "stream-1",
		Error:    &FrameError{Code: CodeInternal, Message: "stack detail for the host log"},
	})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !strings.Contains(string(frame), `"error":"internal"`) {
		t.Errorf("encoded frame = %s, want the error field to be the code string", frame)
	}
	if strings.Contains(string(frame), "stack detail") {
		t.Errorf("encoded frame = %s, want the error message omitted", frame)
	}
}

// TestEnvelopeKeySet fixes the exact keys each shape of frame puts on the wire,
// including the optional fields an unset frame omits rather than sending empty.
func TestEnvelopeKeySet(t *testing.T) {
	t.Parallel()

	t.Run("every field set", func(t *testing.T) {
		t.Parallel()

		raw, err := Encode(Frame{
			ID:       "frame-1",
			Type:     TypeStreamError,
			StreamID: "stream-1",
			Seq:      2,
			Payload:  json.RawMessage(`{"detail":"x"}`),
			Error:    &FrameError{Code: CodeInternal},
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}

		want := []string{"error", "id", "payload", "seq", "stream_id", "type"}
		if got := envelopeKeys(t, raw); !slices.Equal(got, want) {
			t.Errorf("envelope keys = %v, want %v", got, want)
		}
	})

	t.Run("a frame with no id omits the key", func(t *testing.T) {
		t.Parallel()

		raw, err := Encode(Frame{
			Type:     TypeStreamData,
			StreamID: "stream-1",
			Seq:      1,
			Payload:  json.RawMessage(`{"d":"x"}`),
		})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if strings.Contains(string(raw), `"id"`) {
			t.Errorf("encoded frame = %s, want the id key omitted rather than sent empty", raw)
		}

		want := []string{"payload", "seq", "stream_id", "type"}
		if got := envelopeKeys(t, raw); !slices.Equal(got, want) {
			t.Errorf("envelope keys = %v, want %v", got, want)
		}
	})

	t.Run("the zero frame", func(t *testing.T) {
		t.Parallel()

		raw, err := Encode(Frame{})
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if got, want := string(raw), `{"type":""}`; got != want {
			t.Errorf("encoded zero frame = %s, want %s", got, want)
		}
	})
}

// TestStreamDataFrameCarriesSeqOnTheWire proves the stream writer's first frame
// puts an explicit sequence number on the wire, which is why the counter starts
// at 1: a 0 would be dropped by the omitempty tag.
func TestStreamDataFrameCarriesSeqOnTheWire(t *testing.T) {
	t.Parallel()

	frame, err := StreamDataFrame("stream-1", 1, map[string]string{"line": "hello"})
	if err != nil {
		t.Fatalf("StreamDataFrame: %v", err)
	}
	if frame.ID == "" {
		t.Error("StreamDataFrame left the frame id empty")
	}

	raw, err := Encode(frame)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !strings.Contains(string(raw), `"seq":1`) {
		t.Errorf("encoded frame = %s, want an explicit \"seq\":1", raw)
	}

	want := []string{"id", "payload", "seq", "stream_id", "type"}
	if got := envelopeKeys(t, raw); !slices.Equal(got, want) {
		t.Errorf("envelope keys = %v, want %v", got, want)
	}
}

// TestStreamDataFrameRefusesSeqZeroAndAnEmptyStreamID holds the writer to the
// two rules that keep a stream readable on the control plane: the stream id is
// the routing key, and the per-stream counter starts at 1 so no frame's seq is
// lost to the omitempty tag.
func TestStreamDataFrameRefusesSeqZeroAndAnEmptyStreamID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		streamID string
		seq      uint64
		wantText string
	}{
		{
			name:     "seq zero",
			streamID: "stream-1",
			seq:      0,
			wantText: "seq must start at 1 (got 0)",
		},
		{
			name:     "empty stream id",
			streamID: "",
			seq:      1,
			wantText: "stream id is empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := StreamDataFrame(tc.streamID, tc.seq, map[string]string{"data": "typed-secret"})
			if err == nil {
				t.Fatalf("StreamDataFrame(%q, %d) = nil error, want a refusal", tc.streamID, tc.seq)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("error = %q, want it to name %q", err, tc.wantText)
			}
			if tc.seq == 0 {
				if !errors.Is(err, errSeqZero) {
					t.Errorf("error = %v, want it to wrap errSeqZero", err)
				}
				if !strings.Contains(err.Error(), tc.streamID) {
					t.Errorf("error = %q, want it to name the stream %q", err, tc.streamID)
				}
			}
			if strings.Contains(err.Error(), "typed-secret") {
				t.Errorf("error = %q, want it to echo no payload contents", err)
			}
		})
	}
}

// TestDecodeIgnoresUnknownEnvelopeFields holds the agent to the policy the
// control plane's Frame.decode applies: a field a newer control plane adds is
// ignored rather than failing the frame, the known fields still decode, and the
// unknown key is not carried on.
func TestDecodeIgnoresUnknownEnvelopeFields(t *testing.T) {
	t.Parallel()

	raw := []byte(`{"type":"hello","new_field":{"nested":1},"id":"frame-1","payload":{"v":1}}`)

	frame, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if frame.Type != TypeHello {
		t.Errorf("decoded Type = %q, want %q", frame.Type, TypeHello)
	}
	if frame.ID != "frame-1" {
		t.Errorf("decoded ID = %q, want %q", frame.ID, "frame-1")
	}
	if frame.StreamID != "" || frame.Seq != 0 || frame.Error != nil {
		t.Errorf("decoded optional fields = (%q, %d, %+v), want their zero values",
			frame.StreamID, frame.Seq, frame.Error)
	}
	if string(frame.Payload) != `{"v":1}` {
		t.Errorf("decoded Payload = %s, want %s", frame.Payload, `{"v":1}`)
	}

	encoded, err := Encode(frame)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if strings.Contains(string(encoded), "new_field") {
		t.Errorf("re-encoded frame = %s, want the unknown key dropped", encoded)
	}
}

// TestDecodeAcceptsTrailingWhitespaceAndANullError covers the two inputs that
// are valid JSON but look unlike a plain frame: trailing formatting whitespace
// and an explicit null in an optional field.
func TestDecodeAcceptsTrailingWhitespaceAndANullError(t *testing.T) {
	t.Parallel()

	frame, err := Decode([]byte("{\"type\":\"response\",\"error\":null}\n"))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if frame.Type != TypeResponse {
		t.Errorf("decoded Type = %q, want %q", frame.Type, TypeResponse)
	}
	if frame.Error != nil {
		t.Errorf("decoded Error = %+v, want nil for a null error field", frame.Error)
	}
}

// TestDecodeRefusesMalformedInput covers the envelope a peer must not be able to
// smuggle past the parser: a second value or trailing bytes, a truncated frame,
// an empty read, and a known field carrying the wrong type.
func TestDecodeRefusesMalformedInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		raw      string
		wantText string
	}{
		{
			name:     "trailing value",
			raw:      `{"type":"ping"}{"type":"pong"}`,
			wantText: "trailing data",
		},
		{
			name:     "trailing bytes",
			raw:      `{"type":"ping"} x`,
			wantText: "trailing data",
		},
		{
			name:     "truncated frame",
			raw:      `{"type":"ping"`,
			wantText: "decode frame",
		},
		{
			name:     "empty input",
			raw:      "",
			wantText: "decode frame",
		},
		{
			name:     "non-string id",
			raw:      `{"type":"ping","id":7}`,
			wantText: "decode frame",
		},
		{
			name:     "non-string error",
			raw:      `{"type":"stream.error","error":{"code":"x","message":"y"}}`,
			wantText: "frame error must be the error code string",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			frame, err := Decode([]byte(tc.raw))
			if err == nil {
				t.Fatalf("Decode(%s) = %+v, want an error", tc.raw, frame)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("Decode(%s) error = %q, want it to name %q", tc.raw, err, tc.wantText)
			}
		})
	}
}

// TestSeqTrackerReportsGapsWithoutRepair walks one stream through a first
// frame, consecutive frames, a skip, a duplicate and a reordered frame, then a
// second skip: the report counts the frames that never arrived and the
// watermark never moves backwards.
func TestSeqTrackerReportsGapsWithoutRepair(t *testing.T) {
	t.Parallel()

	tracker := NewSeqTracker(maxTrackedStreams)

	if gap, missing := tracker.Observe("stream-1", 1); gap || missing != 0 {
		t.Errorf("first frame: Observe(1) = (%v, %d), want (false, 0)", gap, missing)
	}
	if gap, missing := tracker.Observe("stream-1", 2); gap || missing != 0 {
		t.Errorf("consecutive frame: Observe(2) = (%v, %d), want (false, 0)", gap, missing)
	}
	if gap, missing := tracker.Observe("stream-1", 5); !gap || missing != 2 {
		t.Errorf("after a skip: Observe(5) = (%v, %d), want (true, 2)", gap, missing)
	}
	if gap, missing := tracker.Observe("stream-1", 5); gap || missing != 0 {
		t.Errorf("duplicate frame: Observe(5) = (%v, %d), want (false, 0)", gap, missing)
	}
	if gap, missing := tracker.Observe("stream-1", 3); gap || missing != 0 {
		t.Errorf("reordered frame: Observe(3) = (%v, %d), want (false, 0)", gap, missing)
	}
	// The watermark is still 5: had the reordered frame rewound it, this would
	// report a gap of 4 rather than the single frame that is actually missing.
	if gap, missing := tracker.Observe("stream-1", 7); !gap || missing != 1 {
		t.Errorf("after a reordered frame: Observe(7) = (%v, %d), want (true, 1)", gap, missing)
	}
	// Streams are tracked independently: another stream's first frame is not a gap.
	if gap, missing := tracker.Observe("stream-2", 9); gap || missing != 0 {
		t.Errorf("first frame of a second stream: Observe(9) = (%v, %d), want (false, 0)", gap, missing)
	}
}

// TestSeqTrackerForgetDropsAStream proves a finished stream frees its slot: the
// next frame on that id is treated as a first frame again.
func TestSeqTrackerForgetDropsAStream(t *testing.T) {
	t.Parallel()

	tracker := NewSeqTracker(maxTrackedStreams)
	tracker.Observe("stream-1", 4)

	tracker.Forget("stream-1")
	if gap, missing := tracker.Observe("stream-1", 10); gap || missing != 0 {
		t.Errorf("after Forget: Observe(10) = (%v, %d), want (false, 0)", gap, missing)
	}

	// Forgetting a stream that was never seen is a no-op.
	tracker.Forget("never-seen")
}

// TestSeqTrackerEvictionKeepsTheMapBounded proves the ceiling is fixed and
// enforced: a peer cannot grow the tracker's memory by inventing stream ids,
// and the least-recently-seen stream is the one evicted.
func TestSeqTrackerEvictionKeepsTheMapBounded(t *testing.T) {
	t.Parallel()

	if got := NewSeqTracker(0).maxStreams; got != maxTrackedStreams {
		t.Errorf("NewSeqTracker(0).maxStreams = %d, want %d", got, maxTrackedStreams)
	}
	if got := NewSeqTracker(maxTrackedStreams + 1).maxStreams; got != maxTrackedStreams {
		t.Errorf("NewSeqTracker(%d).maxStreams = %d, want %d",
			maxTrackedStreams+1, got, maxTrackedStreams)
	}

	tracker := NewSeqTracker(maxTrackedStreams)
	total := maxTrackedStreams + 10
	for i := 0; i < total; i++ {
		tracker.Observe(fmt.Sprintf("stream-%d", i), 1)
	}

	tracker.mu.Lock()
	tracked := len(tracker.streams)
	_, oldestKept := tracker.streams["stream-0"]
	tracker.mu.Unlock()

	if tracked != maxTrackedStreams {
		t.Errorf("tracked streams = %d after %d streams, want the %d ceiling",
			tracked, total, maxTrackedStreams)
	}
	if oldestKept {
		t.Error("stream-0 is still tracked, want the least-recently-seen stream evicted")
	}
}

// TestOpConstantsMatchTheBackendVocabulary pins the closed op surface to the
// sixteen names backend/app/agent_hub/protocol.py SUPPORTED_OPS carries: the two
// halves of the wire contract cannot drift apart without failing here.
func TestOpConstantsMatchTheBackendVocabulary(t *testing.T) {
	t.Parallel()

	want := []string{
		"docker.list",
		"docker.inspect",
		"docker.logs",
		"docker.start",
		"docker.stop",
		"docker.restart",
		"docker.pull",
		"pty.open",
		"pty.input",
		"pty.resize",
		"pty.close",
		"deploy.run",
		"deploy.rollback",
		"logs.read",
		"probe.run",
		"stream.close",
	}
	got := []string{
		OpDockerList,
		OpDockerInspect,
		OpDockerLogs,
		OpDockerStart,
		OpDockerStop,
		OpDockerRestart,
		OpDockerPull,
		OpPtyOpen,
		OpPtyInput,
		OpPtyResize,
		OpPtyClose,
		OpDeployRun,
		OpDeployRollback,
		OpLogsRead,
		OpProbeRun,
		OpStreamClose,
	}

	if !slices.Equal(got, want) {
		t.Errorf("op vocabulary = %v, want %v", got, want)
	}

	seen := make(map[string]struct{}, len(got))
	for _, op := range got {
		if _, duplicate := seen[op]; duplicate {
			t.Errorf("op %q is declared twice", op)
		}
		seen[op] = struct{}{}
	}
	if len(seen) != 16 {
		t.Errorf("distinct ops = %d, want 16", len(seen))
	}

	// Configuration sync is a frame type, never an op: the control plane sends it
	// with no op key in the payload, so there is no op constant spelling it.
	if TypeConfigSync != "config.sync" {
		t.Errorf("TypeConfigSync = %q, want %q", TypeConfigSync, "config.sync")
	}
	if _, isOp := seen[TypeConfigSync]; isOp {
		t.Errorf("op vocabulary carries %q, want configuration sync identified by the frame type alone", TypeConfigSync)
	}
}
