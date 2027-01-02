// Package channel owns the single agent-initiated WebSocket control channel
// between a managed host and the Fleetview control plane. The agent dials out;
// the control plane never opens a connection to a host (plan 0.4.2), so every
// operator action — Docker verbs, PTY frames, deploys, log reads, probes and
// configuration sync — travels as a typed frame over this one socket.
// Metrics and log lines do not depend on it: they keep flowing over HTTPS
// ingest while the channel is down, so a channel outage removes operator
// actions and nothing else.
//
// The envelope defined here is byte-compatible with the backend's
// backend/app/agent_hub/protocol.py: six fields named id, type, stream_id,
// seq, payload and error. The rest of the package (client, router, pty, docker,
// logs, deploy) compiles against the constants and helpers declared in this
// file.
package channel

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/google/uuid"
)

// Frame is the single envelope every message on the agent control channel
// uses, whichever request or stream it belongs to. One socket carries many
// concurrent streams: ID correlates a request with its response, StreamID
// scopes the message to one stream, and Seq is the per-stream frame counter
// (plan 0.4.5) — never a global one.
//
// The JSON field names and value shapes are fixed: the backend's protocol
// dataclass uses the same six names with the same types, so renaming one or
// changing the shape of `error` breaks the channel silently.
//
// Every optional envelope field is omitted when unset, which is how the control
// plane reads an absent key: it decodes a missing id, stream_id, seq or error
// as None (backend/app/agent_hub/protocol.py Frame.to_dict leaves unset fields
// out for the same reason). An agent frame with no id therefore omits the "id"
// key instead of sending "id": "", because an empty string decodes as "" and
// would read differently from an absent one.
type Frame struct {
	ID       string `json:"id,omitempty"`
	Type     string `json:"type"`
	StreamID string `json:"stream_id,omitempty"`
	// Seq numbers a stream's frames from 1, never 0. It is tagged omitempty, so
	// a sequence number of 0 is the zero value and would be dropped from the
	// wire, leaving the control plane's SeqTracker with no number to observe;
	// 0 therefore means "belongs to no stream" and StreamDataFrame refuses it.
	Seq     uint64          `json:"seq,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   *FrameError     `json:"error,omitempty"`
}

// FrameError is the failure detail a frame carries. Code is a stable machine
// identifier (see the Code* constants) and Message is the human-readable
// explanation the handler logs; neither is ever a raw stack trace or a
// free-form string standing in for a code.
//
// Only Code travels. The control plane's envelope declares `error` as the code
// string — backend/app/agent_hub/protocol.py holds Frame.error: str | None and
// backend/app/schemas/agent.py mirrors it in AgentFrameEnvelope.error — and
// MarshalJSON below writes that string alone. The control plane's parser still
// accepts the {"code", "message"} object an earlier agent build sent and
// normalises it to its code, so an object would be understood there, but the
// code string is the shape the contract declares and the one this agent writes.
// Message therefore stays on the host, beside the code, and never reaches the
// wire.
type FrameError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// MarshalJSON renders the error as the envelope's `error` field: the stable
// code string, never an object. A frame built with a Message still encodes to
// a valid frame; the message is simply not part of the wire contract.
func (e FrameError) MarshalJSON() ([]byte, error) {
	return json.Marshal(e.Code)
}

// UnmarshalJSON reads the envelope's `error` field, which is the stable code
// string. Any value that is not a string is refused here, naming the field,
// rather than being dropped silently and hiding a peer's protocol fault.
func (e *FrameError) UnmarshalJSON(data []byte) error {
	var code string
	if err := json.Unmarshal(data, &code); err != nil {
		return fmt.Errorf("frame error must be the error code string: %w", err)
	}
	*e = FrameError{Code: code}
	return nil
}

// Frame types the agent sends to the control plane. Plan 0.7.3 lists these
// under "Inbound messages" of the agent channel, named from the control
// plane's side of the socket.
const (
	TypeHello       = "hello"
	TypePing        = "ping"
	TypeResponse    = "response"
	TypeStreamData  = "stream.data"
	TypeStreamEnd   = "stream.end"
	TypeStreamError = "stream.error"
)

// Frame types the control plane sends to the agent. Plan 0.7.3 lists these
// under "Outbound messages" of the agent channel.
const (
	TypeRequest    = "request"
	TypeStreamOpen = "stream.open"
	TypeStreamAck  = "stream.ack"
	TypeConfigSync = "config.sync"
	TypePong       = "pong"
)

// IsInbound reports whether typ is a frame the agent sends into the control
// plane (the control plane's inbound vocabulary).
func IsInbound(typ string) bool {
	switch typ {
	case TypeHello, TypePing, TypeResponse, TypeStreamData, TypeStreamEnd, TypeStreamError:
		return true
	default:
		return false
	}
}

// IsOutbound reports whether typ is a frame the control plane sends out to the
// agent (the control plane's outbound vocabulary).
func IsOutbound(typ string) bool {
	switch typ {
	case TypeRequest, TypeStreamOpen, TypeStreamAck, TypeConfigSync, TypePong:
		return true
	default:
		return false
	}
}

// Operation names carried in the payload of a TypeRequest or TypeStreamOpen
// frame. This is the closed op surface of the agent: the router dispatches on
// exactly these names and answers anything else with CodeUnsupported, so
// adding an op here is the only way to widen what the control plane can ask a
// host to do.
//
// The names are the host operations plan 0.4.3 enumerates — the docker verbs,
// the terminal's open, input, resize and close, the deploy run and rollback,
// the log backfill and the probe — plus the terminal's flow-control pair
// (pty.pause and pty.resume, plan 0.4.5) and the per-stream keepalive the orphan
// reapers measure. There is deliberately no generic stream-close op: a
// terminal stream ends with pty.close, and every other stream ends when the
// control plane stops its keepalive and the agent reaps the orphan.
//
// Configuration sync is deliberately not an op. A pushed host configuration
// arrives as a TypeConfigSync frame and is identified by that frame type alone,
// with no "op" key in its payload (plan 0.7.3 lists config.sync among the
// outbound frame types; backend/app/agent_hub/protocol.py config_sync_frame
// carries the configuration and no op), so there is no op constant for it here.
const (
	OpDockerList    = "docker.list"
	OpDockerInspect = "docker.inspect"
	OpDockerLogs    = "docker.logs"
	OpDockerStart   = "docker.start"
	OpDockerStop    = "docker.stop"
	OpDockerRestart = "docker.restart"
	OpDockerPull    = "docker.pull"

	OpPtyOpen   = "pty.open"
	OpPtyInput  = "pty.input"
	OpPtyResize = "pty.resize"
	// OpPtyPause and OpPtyResume are the terminal's flow control (plan 0.4.5):
	// the control plane pauses a stream whose browser buffer is full so the PTY
	// pushes back on the program, and resumes it when there is room again.
	OpPtyPause  = "pty.pause"
	OpPtyResume = "pty.resume"
	OpPtyClose  = "pty.close"

	OpDeployRun      = "deploy.run"
	OpDeployRollback = "deploy.rollback"

	OpLogsRead = "logs.read"
	OpProbeRun = "probe.run"

	// OpStreamKeepalive is the control plane's per-stream heartbeat. It sends
	// one for every stream it keeps open (plan 0.4.5), which is what lets a
	// terminal session outlive pty.idle_timeout while an operator is thinking
	// and still be reaped as an orphan when the control plane goes away.
	OpStreamKeepalive = "stream.keepalive"
)

// Stable error codes for FrameError.Code. They are part of the wire contract
// and safe to show in the dashboard; a code keeps its value across releases.
const (
	CodeUnsupported    = "unsupported"
	CodeBusy           = "busy"
	CodeInvalidPayload = "invalid_payload"
	CodeMalformedFrame = "malformed_frame"
	CodeTimeout        = "timeout"
	CodeCancelled      = "cancelled"
	CodeInternal       = "internal"
)

// Handler files add their own stable codes beside the Code* set above:
// runtime_unavailable, unknown_container, invalid_reference and daemon_error
// in docker.go; unknown_source and path_not_allowed in logs.go;
// repo_path_unavailable, systemd_unavailable and deploy_failed in deploy.go;
// pty_unavailable and pty_limit in pty.go. A code is never a free-form message
// — a failure with no stable code of its own is CodeInternal.

// Encode serialises a frame for the wire.
func Encode(f Frame) ([]byte, error) {
	raw, err := json.Marshal(f)
	if err != nil {
		return nil, fmt.Errorf("encode frame %s: %w", f.Type, err)
	}
	return raw, nil
}

// Decode parses a frame envelope. The body must be a single JSON object that
// carries a non-empty type: a bare null, an array, a number, a string and a
// boolean are all refused as "frame JSON must be an object", and an object
// with no type — an empty object, a null type, an empty string or a misspelt
// key — is refused as "frame is missing the type field". That is the same set
// of rules the control plane's Frame.decode applies in
// backend/app/agent_hub/protocol.py, so both ends of the channel agree on what
// a frame is.
//
// An unknown non-empty type spelling is deliberately still accepted: the agent
// is forward-compatible with a newer control plane (plan 0.1.3), so a frame
// type this build does not know must decode and reach the dispatcher — which
// logs it against IsInbound/IsOutbound and answers it with CodeUnsupported —
// rather than failing the socket.
//
// Unknown envelope fields are ignored, the same policy the control plane's
// Frame.decode applies: a newer control plane can add an envelope field without
// breaking every agent already deployed on a host, and a field an older agent
// sends does not fail the newer parser either. The six known fields keep their
// declared types — a non-string id, a non-integer seq or an error that is not
// the code string still fails — and bytes after the first JSON value remain an
// error so a malformed read is never mistaken for a valid frame.
//
// A decode failure is returned to the caller with no frame to dispatch and no
// trustworthy id, stream id or type to correlate a reply with, so it is never
// answered on the wire: the channel's read loop refuses the message, logs the
// refusal at WARN with its byte length and never its body, and keeps the
// connection open, because one malformed frame from a newer control plane must
// not drop every open stream. Nothing is dropped silently.
func Decode(raw []byte) (Frame, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))

	// The first value is read raw so the body's own shape can be checked:
	// decoding straight into Frame would let encoding/json accept a bare null
	// as a no-op and leave the zero Frame with a nil error, which the control
	// plane's parser refuses. A JSON syntax error still fails here, in
	// "decode frame: ..." form.
	var body json.RawMessage
	if err := dec.Decode(&body); err != nil {
		return Frame{}, fmt.Errorf("decode frame: %w", err)
	}
	if body = bytes.TrimSpace(body); len(body) == 0 || body[0] != '{' {
		return Frame{}, errors.New("decode frame: frame JSON must be an object")
	}

	var f Frame
	if err := json.Unmarshal(body, &f); err != nil {
		return Frame{}, fmt.Errorf("decode frame: %w", err)
	}

	// A frame with no type cannot be routed or classified: IsInbound and
	// IsOutbound both reject it, so it is not a frame at all and is refused
	// here rather than handed on as a zero value the dispatcher must guess at.
	if f.Type == "" {
		return Frame{}, errors.New("decode frame: frame is missing the type field")
	}

	// A second value (or any trailing byte) means the peer sent more than one
	// frame in a message, which this envelope cannot represent.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("unexpected trailing value")
		}
		return Frame{}, fmt.Errorf("decode frame %s: trailing data after frame: %w", f.Type, err)
	}
	return f, nil
}

// DecodePayload unmarshals f.Payload into v. The payload body belongs to the
// peer, which may add fields, so unknown payload fields are accepted here — the
// same policy Decode applies to the envelope's unknown keys. An empty or null
// payload is not an error: a request that takes no arguments decodes cleanly
// and leaves v untouched. A payload with its own closed shape is the exception:
// a config.sync push is decoded by config.Config.ApplySync, which refuses
// unknown fields so a reshaped push cannot silently clear the managed lists.
func DecodePayload(f Frame, v any) error {
	payload := bytes.TrimSpace(f.Payload)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(payload, v); err != nil {
		return fmt.Errorf("decode payload of %s frame %s: %w", f.Type, f.ID, err)
	}
	return nil
}

// NewID mints a frame, stream or request identifier. It is the one place ids
// are generated, so every id on the channel is a UUID string.
func NewID() string {
	return uuid.NewString()
}

// ErrorFrame builds the error frame a failed handler answers with. It echoes
// the incoming frame's id and stream id so the backend can correlate the
// failure: a frame that belonged to a stream is answered with a stream.error
// carrying that stream id, and a one-shot request with a response frame. Only
// code travels on the wire (see FrameError); the handler logs message beside
// the failure it is answering.
func ErrorFrame(in Frame, code, message string) Frame {
	typ := TypeStreamError
	if in.StreamID == "" {
		typ = TypeResponse
	}
	return Frame{
		ID:       in.ID,
		Type:     typ,
		StreamID: in.StreamID,
		Error:    &FrameError{Code: code, Message: message},
	}
}

// ResponseFrame builds a successful response to the request in, echoing its id
// and stream id. A nil payload produces a frame with no payload field.
func ResponseFrame(in Frame, payload any) (Frame, error) {
	raw, err := marshalFramePayload(payload)
	if err != nil {
		return Frame{}, fmt.Errorf("encode response frame %s: %w", in.ID, err)
	}
	return Frame{
		ID:       in.ID,
		Type:     TypeResponse,
		StreamID: in.StreamID,
		Payload:  raw,
	}, nil
}

// errSeqZero is the cause StreamDataFrame returns for a frame numbered 0: a
// stream's per-frame counter starts at 1, so 0 is a caller defect rather than a
// number the envelope can carry. It is a sentinel so a caller can check the
// rule with errors.Is instead of matching the message text.
var errSeqZero = errors.New("seq must start at 1")

// StreamDataFrame builds the seq-th data frame of a stream. The stream id must
// be non-empty: the backend routes frames by stream id and cannot attribute a
// frame without one. The per-stream counter starts at 1, never 0, because Seq
// is tagged `json:"seq,omitempty"` (see Frame): a sequence number of 0 is the
// zero value and would be dropped from the wire, so the control plane would
// see no sequence number on the stream's first frame at all.
func StreamDataFrame(streamID string, seq uint64, payload any) (Frame, error) {
	if streamID == "" {
		return Frame{}, errors.New("encode stream.data frame: stream id is empty")
	}
	if seq == 0 {
		return Frame{}, fmt.Errorf(
			"encode stream.data frame for stream %s: %w (got 0)", streamID, errSeqZero,
		)
	}
	raw, err := marshalFramePayload(payload)
	if err != nil {
		return Frame{}, fmt.Errorf("encode stream.data frame for stream %s seq %d: %w", streamID, seq, err)
	}
	return Frame{
		ID:       NewID(),
		Type:     TypeStreamData,
		StreamID: streamID,
		Seq:      seq,
		Payload:  raw,
	}, nil
}

// marshalFramePayload renders a payload value into the raw JSON a frame
// carries. A nil payload stays absent rather than becoming the literal null,
// so a response with no body omits the field on the wire.
func marshalFramePayload(payload any) (json.RawMessage, error) {
	if payload == nil {
		return nil, nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// maxTrackedStreams is the hard ceiling on the SeqTracker's per-stream map.
// One control socket carries a handful of streams — at most two terminals per
// host, a few container log streams, one deployment at a time — so 256 is far
// above any legitimate peer. The ceiling exists so a hostile or buggy peer
// cannot grow the agent's memory by inventing stream ids: the tracker evicts
// its least-recently-seen stream rather than allocating a new entry without
// bound. It is a fixed ceiling, not a tuning knob.
const maxTrackedStreams = 256

// seqEntry is one stream's high-water mark plus the tick at which it was last
// observed, which is what picks the least-recently-seen stream for eviction.
type seqEntry struct {
	last uint64
	age  uint64
}

// SeqTracker keeps the highest seq seen per stream id and reports gaps. A gap
// in the per-stream sequence is the reserved signal that a frame was dropped
// (plan 0.4.5): the tracker reports it and never tries to repair it, because
// reconstructing a dropped terminal or log frame is the caller's decision, not
// the tracker's.
//
// The map holds at most maxTrackedStreams entries and evicts the
// least-recently-seen stream when full. It starts no goroutine and is safe for
// concurrent use through its mutex.
type SeqTracker struct {
	mu         sync.Mutex
	streams    map[string]seqEntry
	maxStreams int
	tick       uint64
}

// NewSeqTracker returns a tracker bounded to maxStreams streams. A value at or
// below zero, or above maxTrackedStreams, is clamped to maxTrackedStreams.
func NewSeqTracker(maxStreams int) *SeqTracker {
	if maxStreams <= 0 || maxStreams > maxTrackedStreams {
		maxStreams = maxTrackedStreams
	}
	return &SeqTracker{
		streams:    make(map[string]seqEntry, maxStreams),
		maxStreams: maxStreams,
	}
}

// Observe records seq as the latest frame of streamID and reports whether it
// skipped sequence numbers. The first frame of a stream never reports a gap
// (there is nothing to compare it with). A seq larger than the highest seen
// reports gap=true with missing counting the frames that should have arrived
// in between; a consecutive seq advances the high-water mark silently. A
// duplicate or reordered frame reports no gap and leaves the high-water mark
// where it was.
func (t *SeqTracker) Observe(streamID string, seq uint64) (gap bool, missing uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// The zero value of SeqTracker is usable: initialise lazily.
	if t.streams == nil {
		t.streams = make(map[string]seqEntry)
	}
	if t.maxStreams <= 0 || t.maxStreams > maxTrackedStreams {
		t.maxStreams = maxTrackedStreams
	}

	t.tick++
	entry, known := t.streams[streamID]
	if !known {
		if len(t.streams) >= t.maxStreams {
			t.evictLocked()
		}
		t.streams[streamID] = seqEntry{last: seq, age: t.tick}
		return false, 0
	}

	entry.age = t.tick
	if seq > entry.last && seq-entry.last > 1 {
		missing = seq - entry.last - 1
		entry.last = seq
		t.streams[streamID] = entry
		return true, missing
	}
	if seq > entry.last {
		entry.last = seq
	}
	t.streams[streamID] = entry
	return false, 0
}

// evictLocked drops the least-recently-seen stream to make room for a new one.
// Scanning a map of at most maxTrackedStreams entries is cheaper than keeping
// a separate recency list. The caller holds t.mu.
func (t *SeqTracker) evictLocked() {
	var (
		oldestID  string
		oldestAge uint64
		found     bool
	)
	for id, entry := range t.streams {
		if !found || entry.age < oldestAge {
			oldestID, oldestAge, found = id, entry.age, true
		}
	}
	if found {
		delete(t.streams, oldestID)
	}
}

// Forget drops the tracking state of one stream once it has ended, freeing its
// slot immediately instead of waiting for it to be evicted.
func (t *SeqTracker) Forget(streamID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.streams, streamID)
}
