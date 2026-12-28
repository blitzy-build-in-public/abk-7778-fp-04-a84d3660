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
type Frame struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"`
	StreamID string          `json:"stream_id,omitempty"`
	Seq      uint64          `json:"seq,omitempty"`
	Payload  json.RawMessage `json:"payload,omitempty"`
	Error    *FrameError     `json:"error,omitempty"`
}

// FrameError is the failure detail a frame carries. Code is a stable machine
// identifier (see the Code* constants) and Message is the human-readable
// explanation the handler logs; neither is ever a raw stack trace or a
// free-form string standing in for a code.
//
// Only Code travels. The control plane's envelope declares `error` as a string
// — backend/app/agent_hub/protocol.py holds Frame.error: str | None and
// backend/app/schemas/agent.py mirrors it in AgentFrameEnvelope.error — and
// marshals it as that string, so an error object here would not match the
// envelope shape the one inbound parser accepts. Message therefore stays on
// the host, beside the code, and never reaches the wire.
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
// string. Decode rejects unknown envelope fields, so any other value is
// refused here too, naming the field, rather than being dropped silently and
// hiding a peer's protocol fault.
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
	OpPtyClose  = "pty.close"

	OpDeployRun      = "deploy.run"
	OpDeployRollback = "deploy.rollback"

	OpLogsRead = "logs.read"
	OpProbeRun = "probe.run"

	// OpConfigSync asks the agent to adopt a pushed host configuration (log
	// sources, deployment targets, service checks); its frame type is
	// TypeConfigSync.
	OpConfigSync = "config.sync"

	// OpStreamClose asks the agent to tear down one open stream. The backend's
	// op allowlist names it for closing any stream kind.
	OpStreamClose = "stream.close"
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
// systemd_unavailable and deploy_failed in deploy.go; pty_unavailable and
// pty_limit in pty.go. A code is never a free-form message — a failure with no
// stable code of its own is CodeInternal.

// Encode serialises a frame for the wire.
func Encode(f Frame) ([]byte, error) {
	raw, err := json.Marshal(f)
	if err != nil {
		return nil, fmt.Errorf("encode frame %s: %w", f.Type, err)
	}
	return raw, nil
}

// Decode parses a frame envelope. Unknown envelope fields are rejected because
// the envelope schema is ours to fix, and bytes after the first JSON value are
// an error so a malformed read is never mistaken for a valid frame. A decode
// failure is returned to the caller, which answers it with a stream.error
// frame carrying CodeMalformedFrame; nothing is dropped silently.
func Decode(raw []byte) (Frame, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()

	var f Frame
	if err := dec.Decode(&f); err != nil {
		return Frame{}, fmt.Errorf("decode frame: %w", err)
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

// DecodePayload unmarshals f.Payload into v. Unlike the envelope, the payload
// body belongs to the peer, which may add fields, so unknown payload fields
// are accepted here. An empty or null payload is not an error: a request that
// takes no arguments decodes cleanly and leaves v untouched.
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

// StreamDataFrame builds the seq-th data frame of a stream. The stream id must
// be non-empty: the backend routes frames by stream id and cannot attribute a
// frame without one.
func StreamDataFrame(streamID string, seq uint64, payload any) (Frame, error) {
	if streamID == "" {
		return Frame{}, errors.New("encode stream.data frame: stream id is empty")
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
