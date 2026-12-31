package channel

import (
	"bytes"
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

// TestMinimalFrameOmitsOptionalFieldsAndRoundTrips holds the smallest frame the
// channel sends — an id and a type, nothing else — to the shape the control
// plane expects: the four optional keys are absent rather than sent as empty
// values, and decoding the result leaves their Go fields at zero.
func TestMinimalFrameOmitsOptionalFieldsAndRoundTrips(t *testing.T) {
	t.Parallel()

	minimal := Frame{ID: "frame-1", Type: TypeHello}
	raw, err := Encode(minimal)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	if got, want := envelopeKeys(t, raw), []string{"id", "type"}; !slices.Equal(got, want) {
		t.Errorf("envelope keys = %v, want %v: a minimal frame carries no optional key", got, want)
	}

	decoded, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if decoded.ID != minimal.ID || decoded.Type != minimal.Type {
		t.Errorf("decoded frame = (%q, %q), want (%q, %q)",
			decoded.ID, decoded.Type, minimal.ID, minimal.Type)
	}
	if decoded.StreamID != "" || decoded.Seq != 0 || decoded.Payload != nil || decoded.Error != nil {
		t.Errorf("decoded optional fields = (%q, %d, %s, %+v), want their zero values",
			decoded.StreamID, decoded.Seq, decoded.Payload, decoded.Error)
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

// TestDecodeAcceptsAnUnknownNonEmptyType holds the parser to the forward
// compatibility boundary the control plane's Frame.decode also keeps: a frame
// type this build does not know is not a malformed envelope, so it decodes and
// can be answered as unsupported instead of closing the socket.
func TestDecodeAcceptsAnUnknownNonEmptyType(t *testing.T) {
	t.Parallel()

	raw := []byte(`{"type":"future.frame","id":"frame-1","payload":{"v":1}}`)

	frame, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if frame.Type != "future.frame" {
		t.Errorf("decoded Type = %q, want %q", frame.Type, "future.frame")
	}
	if frame.ID != "frame-1" {
		t.Errorf("decoded ID = %q, want %q", frame.ID, "frame-1")
	}
	if IsInbound(frame.Type) || IsOutbound(frame.Type) {
		t.Errorf("IsInbound(%q) or IsOutbound(%q) = true, want both false for an unknown type",
			frame.Type, frame.Type)
	}
	if string(frame.Payload) != `{"v":1}` {
		t.Errorf("decoded Payload = %s, want %s", frame.Payload, `{"v":1}`)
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
// an empty read, a body that is not a JSON object — a bare null included — an
// object carrying no type, and a known field carrying the wrong type.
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
		{
			name:     "null body",
			raw:      `null`,
			wantText: "frame JSON must be an object",
		},
		{
			name:     "array body",
			raw:      `[]`,
			wantText: "frame JSON must be an object",
		},
		{
			name:     "number body",
			raw:      `7`,
			wantText: "frame JSON must be an object",
		},
		{
			name:     "string body",
			raw:      `"ping"`,
			wantText: "frame JSON must be an object",
		},
		{
			name:     "boolean body",
			raw:      `true`,
			wantText: "frame JSON must be an object",
		},
		{
			name:     "empty object",
			raw:      `{}`,
			wantText: "frame is missing the type field",
		},
		{
			name:     "payload without a type",
			raw:      `{"payload":{"a":1}}`,
			wantText: "frame is missing the type field",
		},
		{
			name:     "type field under another name",
			raw:      `{"frame_type":"hello"}`,
			wantText: "frame is missing the type field",
		},
		{
			name:     "null type",
			raw:      `{"type":null}`,
			wantText: "frame is missing the type field",
		},
		{
			name:     "empty type",
			raw:      `{"type":""}`,
			wantText: "frame is missing the type field",
		},
		{
			name:     "negative seq",
			raw:      `{"type":"stream.data","stream_id":"s","seq":-1}`,
			wantText: "decode frame",
		},
		{
			name:     "fractional seq",
			raw:      `{"type":"stream.data","stream_id":"s","seq":1.5}`,
			wantText: "decode frame",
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

	// A nil slice is the read a broken socket delivers: an empty read, refused
	// for the same reason as the empty string.
	if frame, err := Decode(nil); err == nil {
		t.Errorf("Decode(nil) = %+v, want an error for an empty read", frame)
	}
}

// TestDecodeNeverPanicsOnHostileInput drives the parser with the shapes a
// hostile or broken peer can put on the wire: truncated and over-nested JSON, a
// non-object body, wrong-typed known fields, a JSON null and an empty object.
// Two things must hold for every one of them: Decode returns rather than
// panicking — a panic on the channel reader would take the host's control
// channel down — and an input that does not error never decodes into a frame
// type either direction classifies, so a malformed envelope can never reach a
// handler looking valid.
//
// A JSON null and an empty object are now refused like every other malformed
// shape, so today every input in this table errors; the type invariant is kept
// because it is the property that makes the leniency of any future change
// non-exploitable: an error-free decode must still carry an undispatched type.
func TestDecodeNeverPanicsOnHostileInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  []byte
	}{
		{name: "truncated object", raw: []byte(`{`)},
		{name: "array body", raw: []byte(`[]`)},
		{name: "empty", raw: []byte("")},
		{name: "nil slice", raw: nil},
		{name: "json null", raw: []byte("null")},
		{name: "empty object", raw: []byte(`{}`)},
		{name: "number body", raw: []byte(`42`)},
		{name: "string body", raw: []byte(`"hello"`)},
		{name: "boolean body", raw: []byte(`true`)},
		{name: "object id", raw: []byte(`{"type":"ping","id":{"nested":true}}`)},
		{name: "negative seq", raw: []byte(`{"type":"stream.data","stream_id":"s","seq":-1}`)},
		{name: "fractional seq", raw: []byte(`{"type":"stream.data","stream_id":"s","seq":1.5}`)},
		{name: "numeric error", raw: []byte(`{"type":"stream.error","error":7}`)},
		{name: "object error", raw: []byte(`{"type":"stream.error","error":{"code":"busy"}}`)},
		{name: "over-nested json", raw: bytes.Repeat([]byte("["), 20000)},
		{name: "two frames in one message", raw: []byte(`{"type":"ping"}{"type":"pong"}`)},
		{name: "raw control byte in a string", raw: []byte("{\"type\":\"pi\nng\"}")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("Decode panicked on %q: %v", tc.raw, r)
				}
			}()

			frame, err := Decode(tc.raw)
			if err != nil {
				return
			}
			if IsInbound(frame.Type) || IsOutbound(frame.Type) {
				t.Errorf("Decode(%q) = frame type %q with no error, want an error or an undispatched frame",
					tc.raw, frame.Type)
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
	const total = 1000
	for i := 0; i < total; i++ {
		tracker.Observe(fmt.Sprintf("stream-%d", i), 1)
	}

	newest := fmt.Sprintf("stream-%d", total-1)
	tracker.mu.Lock()
	tracked := len(tracker.streams)
	_, oldestKept := tracker.streams["stream-0"]
	_, newestKept := tracker.streams[newest]
	tracker.mu.Unlock()

	if tracked != maxTrackedStreams {
		t.Errorf("tracked streams = %d after %d streams, want the %d ceiling",
			tracked, total, maxTrackedStreams)
	}
	if oldestKept {
		t.Error("stream-0 is still tracked, want the least-recently-seen stream evicted")
	}
	if !newestKept {
		t.Errorf("%s was evicted, want only the least-recently-seen streams dropped", newest)
	}
}

// TestOpConstantsMatchTheBackendVocabulary pins the agent's half of the closed
// op vocabulary: the eighteen wire names the contract freezes — the plan's host
// operations (plan 0.4.3), the terminal's flow-control ops and the per-stream
// keepalive. A generic stream.close is deliberately absent: the plan's
// host-action surface enumerates pty.close for a terminal, and a stream of any
// other kind ends when the control plane's keepalives stop and the agent reaps
// the orphan. It checks the constants against a literal list and never reads
// backend/app/agent_hub/protocol.py, whose SUPPORTED_OPS carries the same
// eighteen names that backend/tests/unit/test_agent_hub_protocol.py pins.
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
		"pty.pause",
		"pty.resume",
		"pty.close",
		"deploy.run",
		"deploy.rollback",
		"logs.read",
		"probe.run",
		"stream.keepalive",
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
		OpPtyPause,
		OpPtyResume,
		OpPtyClose,
		OpDeployRun,
		OpDeployRollback,
		OpLogsRead,
		OpProbeRun,
		OpStreamKeepalive,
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
	if len(seen) != 18 {
		t.Errorf("distinct ops = %d, want 18", len(seen))
	}
	if _, closed := seen["stream.close"]; closed {
		t.Error(`the op vocabulary carries "stream.close", which the plan's host-action surface does not enumerate`)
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

// TestFrameTypeVocabulariesAreDisjoint pins the two halves of the frame type
// vocabulary: each type belongs to exactly one direction, and a name in neither
// is refused by both so an unknown frame type is never mistaken for a known one.
func TestFrameTypeVocabulariesAreDisjoint(t *testing.T) {
	t.Parallel()

	inbound := []string{TypeHello, TypePing, TypeResponse, TypeStreamData, TypeStreamEnd, TypeStreamError}
	outbound := []string{TypeRequest, TypeStreamOpen, TypeStreamAck, TypeConfigSync, TypePong}

	for _, typ := range inbound {
		if !IsInbound(typ) {
			t.Errorf("IsInbound(%q) = false, want true", typ)
		}
		if IsOutbound(typ) {
			t.Errorf("IsOutbound(%q) = true, want false: an inbound type is not an outbound one", typ)
		}
	}
	for _, typ := range outbound {
		if !IsOutbound(typ) {
			t.Errorf("IsOutbound(%q) = false, want true", typ)
		}
		if IsInbound(typ) {
			t.Errorf("IsInbound(%q) = true, want false: an outbound type is not an inbound one", typ)
		}
	}
	for _, typ := range []string{"", "unknown", "Request", "stream.data ", "stream"} {
		if IsInbound(typ) || IsOutbound(typ) {
			t.Errorf("%q is classified in the frame vocabulary, want it refused by both directions", typ)
		}
	}

	// Operation names are payload vocabulary, not frame types: an op name that
	// either predicate accepted would be routed as though a frame had arrived.
	// docker.list is the one the prompt names, and the rest of the closed op
	// surface is checked beside it.
	for _, op := range []string{
		OpDockerList, OpDockerInspect, OpDockerLogs, OpDockerStart, OpDockerStop,
		OpDockerRestart, OpDockerPull, OpPtyOpen, OpPtyInput, OpPtyResize, OpPtyPause,
		OpPtyResume, OpPtyClose, OpDeployRun, OpDeployRollback, OpLogsRead, OpProbeRun,
		OpStreamKeepalive, "stream.close",
	} {
		if IsInbound(op) || IsOutbound(op) {
			t.Errorf("op %q is classified as a frame type, want both directions to refuse it", op)
		}
	}
}

// TestFrameTypeConstantsMatchTheBackendVocabulary pins the eleven frame types to
// their literal wire spellings. Nothing in the package derives a wire string
// from a constant, so a typo in one would leave every test written against the
// constant green while the control plane silently stopped recognising the frame
// (backend/app/agent_hub/protocol.py FrameType spells the same eleven values).
func TestFrameTypeConstantsMatchTheBackendVocabulary(t *testing.T) {
	t.Parallel()

	pairs := []struct {
		name    string
		got     string
		literal string
	}{
		{"TypeHello", TypeHello, "hello"},
		{"TypePing", TypePing, "ping"},
		{"TypeResponse", TypeResponse, "response"},
		{"TypeStreamData", TypeStreamData, "stream.data"},
		{"TypeStreamEnd", TypeStreamEnd, "stream.end"},
		{"TypeStreamError", TypeStreamError, "stream.error"},
		{"TypeRequest", TypeRequest, "request"},
		{"TypeStreamOpen", TypeStreamOpen, "stream.open"},
		{"TypeStreamAck", TypeStreamAck, "stream.ack"},
		{"TypeConfigSync", TypeConfigSync, "config.sync"},
		{"TypePong", TypePong, "pong"},
	}
	if len(pairs) != 11 {
		t.Fatalf("frame type vocabulary = %d entries, want the 11 the protocol declares", len(pairs))
	}

	seen := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		if pair.got != pair.literal {
			t.Errorf("%s = %q, want the wire value %q", pair.name, pair.got, pair.literal)
		}
		if other, duplicate := seen[pair.got]; duplicate {
			t.Errorf("%s and %s both spell %q, want every frame type distinct", other, pair.name, pair.got)
		}
		seen[pair.got] = pair.name
	}
}

// TestErrorCodeConstantsAreStableWireValues pins the seven stable error codes.
// FrameError.Code is the only part of a failure that reaches the control plane
// and the dashboard, and the contract says a code keeps its value across
// releases, so the spellings are asserted literally rather than through the
// constants the assertions are about.
func TestErrorCodeConstantsAreStableWireValues(t *testing.T) {
	t.Parallel()

	pairs := []struct {
		name    string
		got     string
		literal string
	}{
		{"CodeUnsupported", CodeUnsupported, "unsupported"},
		{"CodeBusy", CodeBusy, "busy"},
		{"CodeInvalidPayload", CodeInvalidPayload, "invalid_payload"},
		{"CodeMalformedFrame", CodeMalformedFrame, "malformed_frame"},
		{"CodeTimeout", CodeTimeout, "timeout"},
		{"CodeCancelled", CodeCancelled, "cancelled"},
		{"CodeInternal", CodeInternal, "internal"},
	}
	if len(pairs) != 7 {
		t.Fatalf("error code vocabulary = %d entries, want the 7 this package declares", len(pairs))
	}

	seen := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		if pair.got != pair.literal {
			t.Errorf("%s = %q, want %q", pair.name, pair.got, pair.literal)
		}
		if other, duplicate := seen[pair.got]; duplicate {
			t.Errorf("%s and %s both spell %q, want every error code distinct", other, pair.name, pair.got)
		}
		seen[pair.got] = pair.name
	}
}

// TestEncodeReportsAnUnmarshallableFrame proves Encode surfaces the encoding
// failure with the frame type named rather than writing a partial frame: a
// payload that is not valid JSON cannot be sent, and the sender must know.
func TestEncodeReportsAnUnmarshallableFrame(t *testing.T) {
	t.Parallel()

	raw, err := Encode(Frame{Type: TypeResponse, Payload: json.RawMessage(`{not json`)})
	if err == nil {
		t.Fatalf("Encode = %s, want an error for an invalid payload", raw)
	}
	if raw != nil {
		t.Errorf("Encode returned %s beside the error, want nil", raw)
	}
	if !strings.Contains(err.Error(), "encode frame "+TypeResponse) {
		t.Errorf("error = %q, want it to name the frame type", err)
	}
}

// TestNewIDMintsDistinctUUIDs proves every identifier the channel mints is
// usable as a correlation key: non-empty, in the canonical 8-4-4-4-12 UUID
// form the backend indexes, and distinct across a thousand calls, since two
// frames sharing an id would let a response be attributed to the wrong request
// or a stream's frames merged with another's.
func TestNewIDMintsDistinctUUIDs(t *testing.T) {
	t.Parallel()

	const calls = 1000

	isCanonicalUUID := func(id string) bool {
		if len(id) != 36 {
			return false
		}
		for i, r := range id {
			if i == 8 || i == 13 || i == 18 || i == 23 {
				if r != '-' {
					return false
				}
				continue
			}
			if !strings.ContainsRune("0123456789abcdef", r) {
				return false
			}
		}
		return true
	}

	seen := make(map[string]struct{}, calls)
	for i := 0; i < calls; i++ {
		id := NewID()
		if id == "" {
			t.Fatal("NewID returned an empty id")
		}
		if !isCanonicalUUID(id) {
			t.Fatalf("NewID returned %q, want the canonical UUID form 8-4-4-4-12", id)
		}
		if _, duplicate := seen[id]; duplicate {
			t.Fatalf("NewID returned %q twice within %d calls", id, calls)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != calls {
		t.Errorf("distinct ids = %d, want %d", len(seen), calls)
	}
}

// TestDecodePayloadCoversThePayloadContract holds DecodePayload to the payload
// policy: an absent, empty or null payload is not an error and leaves the target
// untouched, unknown fields are accepted so a newer peer can add them, and a
// payload of the wrong shape is refused with the frame identified.
func TestDecodePayloadCoversThePayloadContract(t *testing.T) {
	t.Parallel()

	t.Run("empty payloads leave the target untouched", func(t *testing.T) {
		t.Parallel()

		for _, raw := range []string{"", "   ", "null", " null "} {
			target := struct {
				Op string `json:"op"`
			}{Op: "unchanged"}
			frame := Frame{ID: "f-1", Type: TypeRequest, Payload: json.RawMessage(raw)}
			if err := DecodePayload(frame, &target); err != nil {
				t.Errorf("DecodePayload(%q) = %v, want nil", raw, err)
			}
			if target.Op != "unchanged" {
				t.Errorf("DecodePayload(%q) set Op = %q, want the target untouched", raw, target.Op)
			}
		}
	})

	t.Run("unknown payload fields are ignored", func(t *testing.T) {
		t.Parallel()

		var target struct {
			Op      string `json:"op"`
			Payload struct {
				ContainerID string `json:"container_id"`
			} `json:"payload"`
		}
		frame := Frame{
			ID:      "f-2",
			Type:    TypeRequest,
			Payload: json.RawMessage(`{"op":"docker.stop","payload":{"container_id":"c-1"},"added_by_a_newer_peer":7}`),
		}
		if err := DecodePayload(frame, &target); err != nil {
			t.Fatalf("DecodePayload = %v, want nil", err)
		}
		if target.Op != OpDockerStop {
			t.Errorf("decoded op = %q, want %q", target.Op, OpDockerStop)
		}
		if target.Payload.ContainerID != "c-1" {
			t.Errorf("decoded container id = %q, want %q", target.Payload.ContainerID, "c-1")
		}
	})

	t.Run("a payload of the wrong shape is refused", func(t *testing.T) {
		t.Parallel()

		var target struct {
			Port int `json:"port"`
		}
		frame := Frame{ID: "f-3", Type: TypeRequest, Payload: json.RawMessage(`{"port":"eighty"}`)}
		err := DecodePayload(frame, &target)
		if err == nil {
			t.Fatalf("DecodePayload into an int field = %v, want an error", target)
		}
		for _, want := range []string{"decode payload of " + TypeRequest, "frame f-3"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error = %q, want it to name %q", err, want)
			}
		}
	})
}

// TestErrorFrameEchoesTheRequestAndCarriesTheCode covers the error frames a
// handler answers with: a one-shot request is answered with a response frame, a
// streamed request with a stream.error carrying the stream id, both echo the
// frame id so the control plane can correlate the failure, and only the code
// travels on the wire.
func TestErrorFrameEchoesTheRequestAndCarriesTheCode(t *testing.T) {
	t.Parallel()

	request := Frame{ID: "req-1", Type: TypeRequest}
	answered := ErrorFrame(request, CodeUnsupported, "no such operation")
	if answered.Type != TypeResponse {
		t.Errorf("error frame for a request has Type = %q, want %q", answered.Type, TypeResponse)
	}
	if answered.ID != request.ID {
		t.Errorf("error frame ID = %q, want the request's %q", answered.ID, request.ID)
	}
	if answered.StreamID != "" {
		t.Errorf("error frame StreamID = %q, want empty for a one-shot request", answered.StreamID)
	}
	if answered.Error == nil || answered.Error.Code != CodeUnsupported {
		t.Fatalf("error frame Error = %+v, want code %q", answered.Error, CodeUnsupported)
	}
	if answered.Error.Message != "no such operation" {
		t.Errorf("error frame Message = %q, want the handler's explanation kept on the host", answered.Error.Message)
	}

	streamed := Frame{ID: "req-2", Type: TypeStreamOpen, StreamID: "stream-9"}
	streamErr := ErrorFrame(streamed, CodeBusy, "two sessions are already open")
	if streamErr.Type != TypeStreamError {
		t.Errorf("error frame for a stream has Type = %q, want %q", streamErr.Type, TypeStreamError)
	}
	if streamErr.StreamID != streamed.StreamID {
		t.Errorf("error frame StreamID = %q, want the request's %q", streamErr.StreamID, streamed.StreamID)
	}
	if streamErr.ID != streamed.ID {
		t.Errorf("error frame ID = %q, want the request's %q", streamErr.ID, streamed.ID)
	}

	raw, err := Encode(streamErr)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !strings.Contains(string(raw), `"error":"`+CodeBusy+`"`) {
		t.Errorf("encoded error frame = %s, want the code string in the error field", raw)
	}
	if strings.Contains(string(raw), "two sessions") {
		t.Errorf("encoded error frame = %s, want the handler's message left off the wire", raw)
	}
}

// TestResponseFrameAnswersTheRequest covers the success counterpart: the
// response is a response type carrying the payload, the request's id and the
// request's stream id, a nil payload omits the payload field, and a payload that
// cannot be marshalled is reported rather than sent truncated.
func TestResponseFrameAnswersTheRequest(t *testing.T) {
	t.Parallel()

	request := Frame{ID: "req-3", Type: TypeRequest, StreamID: "stream-4"}
	answered, err := ResponseFrame(request, map[string]string{"status": "running"})
	if err != nil {
		t.Fatalf("ResponseFrame: %v", err)
	}
	if answered.Type != TypeResponse {
		t.Errorf("Type = %q, want %q", answered.Type, TypeResponse)
	}
	if answered.ID != request.ID || answered.StreamID != request.StreamID {
		t.Errorf("response ids = (%q, %q), want the request's (%q, %q)",
			answered.ID, answered.StreamID, request.ID, request.StreamID)
	}
	if got, want := string(answered.Payload), `{"status":"running"}`; got != want {
		t.Errorf("Payload = %s, want %s", got, want)
	}

	empty, err := ResponseFrame(request, nil)
	if err != nil {
		t.Fatalf("ResponseFrame(nil payload): %v", err)
	}
	if empty.Payload != nil {
		t.Errorf("Payload = %s, want nil for a nil payload", empty.Payload)
	}
	raw, err := Encode(empty)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if strings.Contains(string(raw), `"payload"`) {
		t.Errorf("encoded empty response = %s, want the payload field omitted", raw)
	}

	if bad, err := ResponseFrame(request, make(chan int)); err == nil {
		t.Fatalf("ResponseFrame of a channel = %+v, want an error", bad)
	} else if !strings.Contains(err.Error(), "encode response frame "+request.ID) {
		t.Errorf("error = %q, want it to name the request id", err)
	}
}

// TestStreamDataFrameReportsAnUnmarshallablePayload covers the third frame
// builder: a payload json cannot encode is refused with the stream and sequence
// named, so the stream writer can report which frame failed.
func TestStreamDataFrameReportsAnUnmarshallablePayload(t *testing.T) {
	t.Parallel()

	frame, err := StreamDataFrame("stream-5", 3, make(chan int))
	if err == nil {
		t.Fatalf("StreamDataFrame with a channel payload = %+v, want an error", frame)
	}
	for _, want := range []string{"stream-5", "seq 3"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to name %q", err, want)
		}
	}
}

// TestMarshalFramePayloadKeepsANilPayloadAbsent covers the shared payload
// helper directly: a nil payload stays absent, a value becomes its JSON, and an
// unmarshallable value is an error.
func TestMarshalFramePayloadKeepsANilPayloadAbsent(t *testing.T) {
	t.Parallel()

	raw, err := marshalFramePayload(nil)
	if err != nil || raw != nil {
		t.Errorf("marshalFramePayload(nil) = (%s, %v), want (nil, nil)", raw, err)
	}
	raw, err = marshalFramePayload(struct {
		OK bool `json:"ok"`
	}{OK: true})
	if err != nil || string(raw) != `{"ok":true}` {
		t.Errorf("marshalFramePayload = (%s, %v), want ({\"ok\":true}, nil)", raw, err)
	}
	if raw, err := marshalFramePayload(make(chan int)); err == nil || raw != nil {
		t.Errorf("marshalFramePayload(chan) = (%s, %v), want (nil, error)", raw, err)
	}
}

// TestSeqTrackerZeroValueIsUsable proves a SeqTracker that was never passed to
// NewSeqTracker still tracks: its map is created on the first Observe and its
// ceiling is clamped, so a zero value cannot grow without bound.
func TestSeqTrackerZeroValueIsUsable(t *testing.T) {
	t.Parallel()

	var tracker SeqTracker
	if gap, missing := tracker.Observe("stream-1", 1); gap || missing != 0 {
		t.Errorf("first Observe on a zero tracker = (%v, %d), want (false, 0)", gap, missing)
	}
	if gap, missing := tracker.Observe("stream-1", 4); !gap || missing != 2 {
		t.Errorf("gapped Observe on a zero tracker = (%v, %d), want (true, 2)", gap, missing)
	}
	if tracker.maxStreams != maxTrackedStreams {
		t.Errorf("zero tracker maxStreams = %d, want the clamped ceiling %d", tracker.maxStreams, maxTrackedStreams)
	}
	if len(tracker.streams) != 1 {
		t.Errorf("zero tracker holds %d streams, want the one observed", len(tracker.streams))
	}
}

// TestSeqTrackerEvictsTheLeastRecentlySeenStream proves the eviction picks by
// recency of observation, not by insertion order: a stream still receiving
// frames keeps its slot while an idle one is dropped.
func TestSeqTrackerEvictsTheLeastRecentlySeenStream(t *testing.T) {
	t.Parallel()

	tracker := NewSeqTracker(2)
	tracker.Observe("stream-1", 1)
	tracker.Observe("stream-2", 1)
	// stream-1 is observed again, so stream-2 is now the least recently seen.
	tracker.Observe("stream-1", 2)
	tracker.Observe("stream-3", 1)

	tracker.mu.Lock()
	_, keptOne := tracker.streams["stream-1"]
	_, keptTwo := tracker.streams["stream-2"]
	_, keptThree := tracker.streams["stream-3"]
	tracked := len(tracker.streams)
	tracker.mu.Unlock()

	if tracked != 2 {
		t.Errorf("tracked streams = %d, want the ceiling of 2", tracked)
	}
	if !keptOne || !keptThree {
		t.Errorf("tracked streams = [stream-1:%v stream-3:%v], want both kept", keptOne, keptThree)
	}
	if keptTwo {
		t.Error("stream-2 is still tracked, want the least recently seen stream evicted")
	}
}
