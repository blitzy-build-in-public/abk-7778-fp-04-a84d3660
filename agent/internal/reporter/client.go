// Package reporter ships the agent's reports to the control plane and owns the
// three things nothing else in the agent may own: the host's monotonic report
// sequence, the smoothed clock offset between the host and the backend, and the
// durability of a report once the collector has produced it (AAP §0.4.2,
// §0.7.1).
//
// A report is stamped exactly once. Report assigns the sequence, persists the
// counter and stamps the reporter-owned fields on the payload before it either
// delivers the payload or appends it — byte for byte — to the bounded on-disk
// spool. Nothing re-stamps a payload: ingest is idempotent on
// (host_id, sequence), so a spooled report that were re-stamped would no longer
// be recognised as the report the control plane may already have evaluated
// (AAP §0.4.2, §0.3.3).
//
// Reliability is expressed as outcome classes rather than as exceptions. A
// refused connection, a ten-second timeout, a server error and a permanently
// refused payload are all Results whose Outcome names what happened, so a caller
// can log the network's state without parsing error text. Report returns an
// error only when the report could neither be delivered nor spooled — the one
// case in which the agent has genuinely lost it (AAP §0.14.1).
//
// Backoff and Spool are exported because they are the agent's shared retry
// policy and bounded queue rather than this file's private helpers:
// internal/tailer builds its own Backoff for log shipping, and this package's
// tests drain the Spool directly. client.go is the transport, the outcome
// classification, the sequence counter and the clock offset; spool.go is the
// durability; backoff.go is the retry policy.
package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fleetview/fleetview/agent/internal/collector"
	"github.com/fleetview/fleetview/agent/internal/config"
)

const (
	// reportSchemaVersion is the schema version every stamped report carries.
	// The control plane accepts only the versions in SUPPORTED_SCHEMA_VERSIONS,
	// which is {1}, and refuses any other (AAP §0.4.2).
	reportSchemaVersion = 1

	// reportsPath is the ingest endpoint a report is posted to; the backend
	// mounts its agent router under /api/v1 and answers this path 202 Accepted
	// (AAP §0.4.2).
	reportsPath = "/api/v1/agent/reports"

	// requestTimeout is the ten-second budget of one delivery attempt. It is the
	// timeout of the default HTTP client and the context of every attempt,
	// because a slow response takes the same spool path as a refused connection
	// (AAP §0.4.2: "slow response — a 10s request timeout produces the same
	// spool path").
	requestTimeout = 10 * time.Second

	// maxResponseBytes bounds how much of a response body is read into memory.
	// A 202 acknowledgement is two booleans and an error envelope is a few
	// hundred bytes, so the limit sits far above anything the control plane
	// sends and guards against a misdirected backend or a proxy answering with
	// something enormous. Whatever lies beyond the limit is drained and
	// discarded so the connection can still go back to the pool.
	maxResponseBytes = 64 << 10

	// defaultMaxFlushPerCycle is how many spooled reports one cycle may replay.
	// One flush runs per report cycle (30 s), so four records per cycle is
	// 8/min against the backend's 10/min per-host ingest limit (AAP §0.7.3),
	// which leaves headroom for the live report and makes recovery paced rather
	// than a thundering herd (AAP §0.4.2: "at a bounded rate so recovery cannot
	// itself overload the control plane").
	defaultMaxFlushPerCycle = 4

	// sequenceFileName holds the last sequence number this host has stamped, in
	// decimal. It is written before the report carrying that number is first
	// attempted, so a restart continues from it instead of reusing a sequence
	// the control plane would read as a duplicate and skip evaluating.
	sequenceFileName = "sequence"

	// sequenceTempName is the temporary file the sequence file is built in and
	// renamed from, so a process killed mid-write leaves the previous number
	// rather than half of one. It sits beside the live file, which keeps the
	// rename atomic within the state directory, and the next write truncates
	// it, so a leftover from a killed process is never litter that needs
	// collecting.
	sequenceTempName = "sequence.tmp"

	// spoolDirName is the subdirectory of state_dir that holds the spool and its
	// pending drop count, kept apart from the tailer's positions-*.json and the
	// sequence file so the three cannot be mistaken for one another.
	spoolDirName = "spool"

	// stateDirMode keeps the state directory private to the agent's user and
	// its group, so an operator can inspect the agent's state without being able
	// to change it; the spool tightens its own files to 0600.
	stateDirMode os.FileMode = 0o750

	// stateFileMode keeps the sequence file unreadable to anyone but the agent's
	// user: it is the only place the report position is recorded.
	stateFileMode os.FileMode = 0o600

	// clockOffsetAlpha is the weight one accepted response carries in the
	// smoothed clock offset: each 2xx moves the reported value a quarter of the
	// way toward what its Date header measured, so one skewed or
	// proxy-rewritten response cannot jump the timestamps of every report
	// (AAP §0.4.2, "Clock handling").
	clockOffsetAlpha = 0.25

	// clockOffsetLimitMS bounds the reported offset. The control plane stores it
	// in hosts.clock_offset_ms, a 32-bit integer column, and ingest writes the
	// value verbatim, so an unbounded value from a misconfigured proxy or a host
	// whose clock is years off would fail to store and every report after it
	// would be refused. A host that far out has a broken clock rather than a
	// skew, so the clamp keeps the reports flowing.
	clockOffsetLimitMS int64 = 1<<31 - 1

	// The bounds on text that came from a response and may reach a log line or
	// an error. The code is a short stable identifier, the message is free text
	// the control plane composed and the cause is a transport error's text; all
	// three are capped so a response cannot become the agent's own log
	// (AAP §0.14.1: agent logs are always safe to paste).
	maxErrorCodeBytes    = 64
	maxErrorMessageBytes = 160
	maxErrorCauseBytes   = 200
)

// Outcome names what one delivery attempt produced, so a caller can log the
// state of the network without parsing error text (AAP §0.4.2, §0.7.1).
type Outcome string

const (
	// OutcomeAccepted is a 2xx whose acknowledgement accepted the report.
	OutcomeAccepted Outcome = "accepted"
	// OutcomeDuplicate is a 2xx whose acknowledgement reported that the control
	// plane had already ingested this (host_id, sequence): evaluation was
	// skipped and the samples were still written.
	OutcomeDuplicate Outcome = "duplicate"
	// OutcomePartial is a 2xx the control plane answered with an error field, or
	// without accepting the report. The payload is retried once immediately and
	// then spooled (AAP §0.4.2).
	OutcomePartial Outcome = "partial"
	// OutcomeUnreachable is a connection refused, a DNS failure, the ten-second
	// timeout or a cancelled context: no response was received.
	OutcomeUnreachable Outcome = "unreachable"
	// OutcomeServerError is any 5xx, including a storage outage. A failed write
	// must never discard a report (AAP §0.3.3), so the payload is spooled.
	OutcomeServerError Outcome = "server_error"
	// OutcomeRejected is any other 4xx and any unexpected 3xx: the payload was
	// refused permanently, is never spooled and is never retried (AAP §0.14.1).
	OutcomeRejected Outcome = "rejected"
	// OutcomeAuthFailure is a 401: the agent token was refused. The payload is
	// not spooled, because a bad token would otherwise fill the 64 MB spool with
	// data that can never be sent.
	OutcomeAuthFailure Outcome = "auth_failure"
)

// Result is what one call reported about the report it carried. Every field is
// meaningful for every outcome, and none of them can carry the agent token.
type Result struct {
	// Outcome is the class the delivery attempt fell into.
	Outcome Outcome
	// StatusCode is the HTTP status of the last response, or 0 when no response
	// was received.
	StatusCode int
	// Spooled reports that the payload is now durable on disk for a later
	// attempt.
	Spooled bool
	// Duplicate reports that the control plane had already ingested this
	// (host_id, sequence) and skipped its evaluation.
	Duplicate bool
	// Dropped is the spool_dropped count this payload carried: reports the agent
	// dropped from its bounded spool since the previous accepted report.
	Dropped int64
	// ClockOffsetMS is the offset applied to the next payload, in milliseconds.
	ClockOffsetMS int64
	// Attempts is 1, or 2 when a partial failure was retried once.
	Attempts int
	// Latency is how long the report's delivery took across its attempts.
	Latency time.Duration
}

// Options is everything a Reporter needs beyond the agent configuration. Token
// and AgentVersion are required; every other field has a documented default for
// its zero value, so an Options literal carries only what it changes.
type Options struct {
	// Token is the per-host agent credential, sent as a Bearer token. It is
	// never logged, never formatted into an error, never stamped into a report
	// and never written to any file: a report carries the host id, not the
	// credential. cmd/fleetview-agent reads it from the token file at mode 0600
	// and hands the value over (AAP §0.4.2, §0.4.3).
	Token string
	// AgentVersion is the binary version stamped into every report as
	// agent_version.
	AgentVersion string
	// Logger receives the reporter's records. Nil selects slog.Default().
	Logger *slog.Logger
	// Now is the clock the reporter reads to derive the clock offset from the
	// backend's Date header. Nil selects time.Now; a test injects one so no
	// assertion depends on the wall clock.
	Now func() time.Time
	// HTTPClient carries out the report requests. Nil selects one client with a
	// ten-second timeout, built once here and reused for every request.
	HTTPClient *http.Client
	// MaxFlushPerCycle bounds how many spooled reports one cycle replays. Zero
	// or less selects 4 — chosen from the backend's 10/min per-host ingest limit
	// so a recovery flush cannot exceed it (see defaultMaxFlushPerCycle).
	MaxFlushPerCycle int
}

// Reporter posts reports to the control plane and owns the agent's report
// durability: the persisted sequence counter, the bounded spool and the smoothed
// clock offset.
//
// Every exported method takes the reporter's mutex, so the sequence counter,
// the spool, the clock offset and the in-flight request cannot interleave: two
// goroutines calling Report cannot reuse a sequence, and a Flush cannot replay a
// record a concurrent Report has just appended.
type Reporter struct {
	mu sync.Mutex

	hostID       string
	agentVersion string
	token        string
	reportsURL   string
	stateDir     string
	sequencePath string
	spool        *Spool
	httpClient   *http.Client
	logger       *slog.Logger
	now          func() time.Time
	maxFlush     int
	backoff      *Backoff

	// lastSequence is the last sequence this host stamped, loaded from
	// sequencePath at construction so a restart continues from it.
	lastSequence int64
	// clockOffsetMS is the smoothed backend-minus-host offset reported on the
	// next payload; hasClockOffset distinguishes "never measured" from "measured
	// as zero", because the first sample initialises the value exactly rather
	// than being averaged against a zero that was never observed.
	clockOffsetMS  int64
	hasClockOffset bool
	closed         bool
}

// New validates its arguments, creates the state directory when it is absent,
// opens the spool and loads the persisted sequence counter.
//
// Every failure is wrapped with %w. A state directory that cannot be created or
// written, a spool that cannot be opened and a sequence file that cannot be read
// are errors: the reporter cannot promise durability for a report whose state it
// cannot hold. A missing sequence file is the normal first start and means the
// sequence begins at 1.
func New(cfg *config.Config, opts Options) (*Reporter, error) {
	if cfg == nil {
		return nil, errors.New("reporter: configuration is required")
	}

	// The backend URL is never echoed into an error: it may carry credentials in
	// its userinfo, and an error reaches the agent's log.
	backendURL := strings.TrimSpace(cfg.BackendURL)
	parsed, err := url.Parse(backendURL)
	if err != nil {
		return nil, errors.New("reporter: the configured backend URL cannot be parsed as a URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, errors.New("reporter: the configured backend URL must be an http or https URL")
	}
	if parsed.Host == "" {
		return nil, errors.New("reporter: the configured backend URL has no host")
	}
	if strings.TrimSpace(cfg.HostID) == "" {
		return nil, errors.New("reporter: the host id is required")
	}
	if opts.Token == "" {
		return nil, errors.New("reporter: the agent token is required")
	}
	if err := validateHeaderValue(opts.Token); err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.AgentVersion) == "" {
		return nil, errors.New("reporter: the agent version is required")
	}
	if strings.TrimSpace(cfg.StateDir) == "" {
		return nil, errors.New("reporter: the state directory is required")
	}

	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: requestTimeout}
	}
	maxFlush := opts.MaxFlushPerCycle
	if maxFlush <= 0 {
		maxFlush = defaultMaxFlushPerCycle
	}

	if err := os.MkdirAll(cfg.StateDir, stateDirMode); err != nil {
		return nil, fmt.Errorf("reporter: create state directory %s: %w", cfg.StateDir, err)
	}
	info, err := os.Stat(cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("reporter: inspect state directory %s: %w", cfg.StateDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("reporter: state directory %s is not a directory", cfg.StateDir)
	}

	spool, err := OpenSpool(filepath.Join(cfg.StateDir, spoolDirName), cfg.SpoolMaxBytes, opts.Logger, opts.Token)
	if err != nil {
		return nil, fmt.Errorf("reporter: open the spool in %s: %w", cfg.StateDir, err)
	}

	sequencePath := filepath.Join(cfg.StateDir, sequenceFileName)
	lastSequence, err := loadSequence(sequencePath, opts.Token, opts.Logger)
	if err != nil {
		return nil, err
	}

	return &Reporter{
		hostID:       cfg.HostID,
		agentVersion: opts.AgentVersion,
		token:        opts.Token,
		reportsURL:   strings.TrimRight(backendURL, "/") + reportsPath,
		stateDir:     cfg.StateDir,
		sequencePath: sequencePath,
		spool:        spool,
		httpClient:   opts.HTTPClient,
		logger:       opts.Logger,
		now:          opts.Now,
		maxFlush:     maxFlush,
		backoff:      NewBackoff(),
		lastSequence: lastSequence,
	}, nil
}

// Report stamps the reporter-owned fields on snap, delivers it to the control
// plane and classifies the outcome.
//
// The caller's snapshot is never modified: the collector owns CollectedAt,
// IntervalSeconds, Metrics, Inventory and Services, and the reporter stamps
// SchemaVersion, HostID, Sequence, ClockOffsetMS, AgentVersion and SpoolDropped
// on a copy at send time (internal/collector's package doc records the split).
//
// The sequence is persisted before any network attempt and before any spool
// append, so a crash can at worst burn a number and can never reuse one. Any
// backlog is flushed, then the payload is built once and either delivered or
// appended to the spool verbatim; nothing re-stamps it.
//
// Report returns a non-nil error only when the report could neither be
// delivered nor spooled — a sequence that cannot be persisted, a payload that
// cannot be encoded, a spool that cannot take the record. Every network outcome,
// including a report the control plane refused permanently and the agent
// therefore dropped, is a Result and a nil error, which is what lets the agent's
// report loop log the network's state without inspecting error strings and keep
// running through a transient failure (AAP §0.14.1).
func (r *Reporter) Report(ctx context.Context, snap collector.Snapshot) (Result, error) {
	if ctx == nil {
		return Result{}, errors.New("reporter: report: context must not be nil")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return Result{}, errors.New("reporter: report: the reporter is closed")
	}

	// The sequence comes first: it is the idempotency key of this report, and a
	// report that cannot have one stamped durably is neither sent nor spooled.
	sequence, err := r.nextSequence()
	if err != nil {
		return Result{}, err
	}

	// A backlog is drained before the live payload is built and before the live
	// report is attempted. Flushing first is what keeps the drop count exact: a
	// spooled record may itself carry spool_dropped, and the flush acknowledges
	// the drops the control plane has just been told about, so the live payload
	// must be built from what is still pending after the flush rather than
	// repeat what a flushed record already reported (AAP §0.4.2: dropped counts
	// are reported on the next accepted report).
	//
	// If the flush stops on a failure that means the control plane is not taking
	// reports at all, the live payload is spooled behind the backlog rather than
	// sent against a backend that has just refused us: recovery stays paced and
	// order is preserved.
	if r.spool.Len() > 0 {
		cycle, ferr := r.flushLocked(ctx)
		if ferr != nil {
			return Result{}, ferr
		}
		if cycle.failure != nil && cycle.blocksLive {
			// The live payload is queued behind the backlog rather than sent, so
			// it is not the report the control plane accepts next and it carries
			// no spool_dropped. The pending drop count stays pending for the
			// report that is accepted: claiming it here would park it on a record
			// the flush reaches only after every record ahead of it, so the next
			// accepted report would carry a fraction of the drops instead of all
			// of them (AAP §0.4.2: dropped counts are reported on the next
			// accepted report).
			body, err := r.encodeReport(snap, sequence, r.clockOffsetMS, 0)
			if err != nil {
				return Result{}, err
			}
			return r.spoolLiveAfterFlushFailure(body, sequence, *cycle.failure)
		}
	}

	// spool_dropped is read when the payload is built, not when it is sent, so
	// the count the payload carries is the one it is acknowledged against. It is
	// the drops no accepted report and no record already queued carries, so a
	// backlog of records that each carry their own count never reports the same
	// drop twice (AAP §0.4.2).
	dropped := r.spool.ClaimableDropped()
	body, err := r.encodeReport(snap, sequence, r.clockOffsetMS, dropped)
	if err != nil {
		return Result{}, err
	}

	return r.conclude(sequence, dropped, body, r.deliver(ctx, body, sequence))
}

// nextSequence returns the sequence this report carries and persists it before
// the report is attempted.
//
// A persist failure is the one case in which the report is neither sent nor
// spooled: reusing a sequence would make the control plane treat a new report as
// a duplicate and silently skip its evaluation (AAP §0.4.2).
func (r *Reporter) nextSequence() (int64, error) {
	next := r.lastSequence + 1
	if err := r.persistSequence(next); err != nil {
		r.log().Error("reporter: the report sequence could not be persisted; the report was not sent",
			"sequence", next,
			"error", r.redactedText(err.Error(), maxErrorCauseBytes),
		)
		return 0, err
	}
	r.lastSequence = next
	return next, nil
}

// loadSequence reads the last sequence number the host stamped. A missing file
// is a first start and means 0, so the first report carries 1.
//
// An unreadable value is treated as 0 and logged at Warn rather than failing
// startup: a host with a damaged counter still has metrics worth reporting, and
// the cost is one report the control plane may read as a duplicate, which skips
// its evaluation only (AAP §0.4.2's idempotency key).
//
// The warning's path attribute is scrubbed of the agent token, because path
// names a file under state_dir and that directory's path can carry the
// credential (AAP §0.14.1: agent logs are always safe to paste).
func loadSequence(path, token string, logger *slog.Logger) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("reporter: read sequence file %s: %w", path, err)
	}
	parsed, perr := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if perr != nil || parsed < 0 {
		logger.Warn("reporter: the sequence file is unreadable; the report sequence restarts at 1 and the control plane may treat the next report as a duplicate",
			"path", RedactToken(token, path))
		return 0, nil
	}
	return parsed, nil
}

// persistSequence writes the sequence number through a temporary file renamed
// into place, so a process killed mid-write leaves the previous number rather
// than half of one. There is no fsync, for the reason spool.go gives for its own
// writes: the failure this has to survive is a killed process, not a power cut.
// The replace and the cleanup of the temporary file run through the spool's
// filesystem seam, because a failed replace whose cleanup also fails is a state
// a healthy filesystem will not produce for a test to exercise.
func (r *Reporter) persistSequence(sequence int64) error {
	temp := filepath.Join(r.stateDir, sequenceTempName)
	if err := os.WriteFile(temp, []byte(strconv.FormatInt(sequence, 10)+"\n"), stateFileMode); err != nil {
		return fmt.Errorf("reporter: write sequence file %s: %w", temp, err)
	}
	if err := spoolFS.rename(temp, r.sequencePath); err != nil {
		if rerr := spoolFS.remove(temp); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return fmt.Errorf("reporter: replace sequence file %s: %w (the temporary file could not be removed: %w)",
				r.sequencePath, err, rerr)
		}
		return fmt.Errorf("reporter: replace sequence file %s: %w", r.sequencePath, err)
	}
	return nil
}

// reportFieldSet is the reporter-owned half of one report.
type reportFieldSet struct {
	hostID        string
	agentVersion  string
	sequence      int64
	clockOffsetMS int64
	spoolDropped  int64
}

// reporterOwned mirrors the reporter-owned wire keys exactly as the backend's
// AgentReport schema validates them (AAP §0.4.2). Keeping them in a type of
// their own is what lets the merge below fix the wire keys independently of the
// collector's Go field names.
type reporterOwned struct {
	SchemaVersion int    `json:"schema_version"`
	HostID        string `json:"host_id"`
	Sequence      int64  `json:"sequence"`
	ClockOffsetMS int64  `json:"clock_offset_ms"`
	AgentVersion  string `json:"agent_version"`
	SpoolDropped  *int64 `json:"spool_dropped,omitempty"`
}

// encodeReport builds the one payload this report will be sent — or spooled —
// as. It is called once per report and its result is never rebuilt: a re-stamped
// payload would no longer match the (host_id, sequence) the control plane
// deduplicates on (AAP §0.3.3).
//
// The reporter-owned fields are stamped on the snapshot first, because Collect
// leaves all six zero by contract and a report sent without them fails backend
// validation: schema_version 0 is refused and host_id must be a ULID. They are
// then re-asserted at the JSON key level, which is what guarantees the wire keys
// (schema_version, host_id, sequence, clock_offset_ms, agent_version and, only
// when there is something to report, spool_dropped) whatever the collector's Go
// types are named or tagged. encoding/json sorts map keys, so the bytes for one
// payload are deterministic.
func (r *Reporter) encodeReport(snap collector.Snapshot, sequence, clockOffsetMS, dropped int64) ([]byte, error) {
	stamped := snap
	stamped.SchemaVersion = reportSchemaVersion
	stamped.HostID = r.hostID
	stamped.Sequence = sequence
	stamped.ClockOffsetMS = clockOffsetMS
	stamped.AgentVersion = r.agentVersion
	stamped.SpoolDropped = dropped

	raw, err := json.Marshal(stamped)
	if err != nil {
		return nil, fmt.Errorf("reporter: encode report sequence %d: %w", sequence, err)
	}

	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("reporter: re-read report sequence %d: %w", sequence, err)
	}
	if doc == nil {
		doc = make(map[string]json.RawMessage, 6)
	}

	owned, err := reporterOwnedFields(reportFieldSet{
		hostID:        r.hostID,
		agentVersion:  r.agentVersion,
		sequence:      sequence,
		clockOffsetMS: clockOffsetMS,
		spoolDropped:  dropped,
	})
	if err != nil {
		return nil, fmt.Errorf("reporter: encode report sequence %d: %w", sequence, err)
	}
	for key, value := range owned {
		doc[key] = value
	}
	if dropped == 0 {
		// spool_dropped is present only when there is something to report, so a
		// host that never dropped a report sends the same payload shape it
		// always has.
		delete(doc, "spool_dropped")
	}

	body, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("reporter: encode report sequence %d: %w", sequence, err)
	}
	return body, nil
}

// reporterOwnedFields renders the reporter-owned keys as raw JSON values.
func reporterOwnedFields(fields reportFieldSet) (map[string]json.RawMessage, error) {
	wire := reporterOwned{
		SchemaVersion: reportSchemaVersion,
		HostID:        fields.hostID,
		Sequence:      fields.sequence,
		ClockOffsetMS: fields.clockOffsetMS,
		AgentVersion:  fields.agentVersion,
	}
	if fields.spoolDropped > 0 {
		dropped := fields.spoolDropped
		wire.SpoolDropped = &dropped
	}
	encoded, err := json.Marshal(wire)
	if err != nil {
		return nil, err
	}
	var rendered map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &rendered); err != nil {
		return nil, err
	}
	return rendered, nil
}

// validateHeaderValue rejects a credential that cannot travel in an HTTP header
// value: a control character, a space or a DEL would split or corrupt the
// Authorization header. The offending value is never echoed into the error.
func validateHeaderValue(token string) error {
	for _, r := range token {
		if r <= ' ' || r == 0x7f {
			return errors.New("reporter: the agent token contains a character that is not valid in a header value")
		}
	}
	return nil
}

// conclude turns one delivery attempt for the live report into the Result the
// caller sees: it applies the sides of the outcome that outlive the call — the
// clock sample, the drop acknowledgement, the spool append and the backoff — and
// logs the outcome class, sequence, status, attempt count and next backoff.
func (r *Reporter) conclude(sequence, dropped int64, body []byte, attempt attempt) (Result, error) {
	// The Date header of a 2xx response is the only clock sample there is; a
	// response that carried none leaves the previous offset untouched.
	r.observeOffset(attempt)

	result := Result{
		Outcome:    attempt.outcome,
		StatusCode: attempt.status,
		Duplicate:  attempt.duplicate,
		Dropped:    dropped,
		Attempts:   attempt.attempts,
		Latency:    attempt.latency,
	}

	switch attempt.outcome {
	case OutcomeAccepted, OutcomeDuplicate:
		r.backoff.Reset()
		if dropped > 0 {
			// The accepted report carried the count, so those drops are spoken
			// for. A count that cannot be recorded is a warning rather than a
			// delivery failure: the report itself was accepted, and the worst
			// case is that the same count is reported once more after a restart.
			if err := r.spool.AckDropped(dropped); err != nil {
				r.log().Warn("reporter: the accepted report's spool drop count could not be recorded",
					"sequence", sequence,
					"error", r.redactedText(err.Error(), maxErrorCauseBytes),
				)
			}
		}
		if attempt.unreadableAck {
			r.log().Warn("reporter: the acknowledgement could not be decoded; treating the report as accepted",
				"sequence", sequence, "status", attempt.status)
		}

	case OutcomePartial, OutcomeUnreachable, OutcomeServerError:
		// The report could not be delivered: it becomes durable here. A failed
		// attempt never acknowledges the drop count, so the next payload carries
		// it again and the field stays exact across a restart mid-send.
		if err := r.spool.Append(body); err != nil {
			r.log().Error("reporter: the report could not be delivered or spooled",
				"sequence", sequence, "outcome", string(attempt.outcome),
				"error", r.redactedText(err.Error(), maxErrorCauseBytes))
			return Result{}, fmt.Errorf("reporter: spool report sequence %d: %w", sequence, err)
		}
		result.Spooled = true
	}

	// A rejected report and a refused credential are never spooled: the first
	// was refused permanently and a retry would only be refused again, and the
	// second would fill the spool with data that cannot be sent until the token
	// is rotated in the dashboard.
	r.logOutcome(sequence, attempt, r.nextBackoff(attempt.outcome))

	result.ClockOffsetMS = r.clockOffsetMS
	return result, nil
}

// spoolLiveAfterFlushFailure handles the live report when the flush that ran
// ahead of it stopped on a failure that means the control plane is not taking
// reports now. The flush's failing Result is returned, marked with the state of
// the live payload.
//
// The live payload is spooled for a transient failure, joining the backlog in
// sequence order. It is not spooled when the credential was refused: the reason
// a 401 is never spooled — a bad token would fill the spool with reports that
// cannot be sent — applies to the live report exactly as it applies to a flush.
func (r *Reporter) spoolLiveAfterFlushFailure(body []byte, sequence int64, failure Result) (Result, error) {
	result := failure
	result.ClockOffsetMS = r.clockOffsetMS
	result.Dropped = 0
	if spoolable(result.Outcome) {
		if err := r.spool.Append(body); err != nil {
			r.log().Error("reporter: the report could not be spooled behind the backlog",
				"sequence", sequence,
				"error", r.redactedText(err.Error(), maxErrorCauseBytes))
			return Result{}, fmt.Errorf("reporter: spool report sequence %d: %w", sequence, err)
		}
		result.Spooled = true
	}
	return result, nil
}

// Flush replays up to MaxFlushPerCycle reports the spool has been holding, oldest
// first, stopping at the first one the control plane does not accept.
//
// Each record is sent verbatim — its own stamped sequence and fields, no new
// sequence and no new clock offset — so the control plane recognises it as the
// report it is and deduplicates a retry by (host_id, sequence) instead of
// scoring it twice (AAP §0.4.2, §0.3.3). A record leaves the spool only once the
// control plane has accepted it: Peek, send, then Ack one record, so a failure
// halfway through loses nothing.
//
// The count flushed is what left the spool having been delivered. The error is
// reserved for spool I/O failures: a send that did not succeed is not an error.
// An unreachable backend, a server error or a partial failure ends the cycle and
// leaves that record and everything after it queued for the next one. A record
// the control plane refuses permanently is dropped instead, because a rejected
// payload is never retried (AAP §0.14.1): leaving it at the head of the spool
// would re-send it on every cycle and hold every newer record behind it.
func (r *Reporter) Flush(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("reporter: flush: context must not be nil")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return 0, errors.New("reporter: flush: the reporter is closed")
	}
	cycle, err := r.flushLocked(ctx)
	return cycle.flushed, err
}

// flushCycle is the outcome of one bounded replay: how many records left the
// spool, and the Result of the send that stopped the cycle when one did.
type flushCycle struct {
	flushed int
	failure *Result
	// blocksLive is set when the failure means the control plane is not taking
	// reports at all, so a live report sent now would fail the same way.
	blocksLive bool
}

// flushLocked replays up to maxFlush spooled records, oldest first. The caller
// holds the reporter's mutex.
func (r *Reporter) flushLocked(ctx context.Context) (flushCycle, error) {
	records, err := r.spool.Peek(r.maxFlush)
	if err != nil {
		return flushCycle{}, fmt.Errorf("reporter: read the spool: %w", err)
	}

	var cycle flushCycle
	for _, record := range records {
		sequence := payloadSequence(record)
		attempt := r.deliver(ctx, record, sequence)
		r.observeOffset(attempt)

		result := Result{
			Outcome:       attempt.outcome,
			StatusCode:    attempt.status,
			Duplicate:     attempt.duplicate,
			Attempts:      attempt.attempts,
			Latency:       attempt.latency,
			ClockOffsetMS: r.clockOffsetMS,
		}

		switch attempt.outcome {
		case OutcomeAccepted, OutcomeDuplicate:
			if err := r.spool.Ack(1); err != nil {
				return cycle, fmt.Errorf("reporter: acknowledge spooled report sequence %d: %w", sequence, err)
			}
			// The record was built while drops were pending, so it carried them
			// as spool_dropped and the control plane has now received them. Ack
			// above has released the record's claim from the spool; subtracting
			// the same count from the pending total is what keeps it from
			// becoming claimable again by the next payload (AAP §0.4.2). A count
			// that cannot be recorded is a warning rather than a delivery
			// failure: the record was accepted, and the worst case is that the
			// count is reported once more.
			if carried := payloadDropped(record); carried > 0 {
				if derr := r.spool.AckDropped(carried); derr != nil {
					r.log().Warn("reporter: the accepted spooled report's spool drop count could not be recorded",
						"sequence", sequence,
						"error", r.redactedText(derr.Error(), maxErrorCauseBytes),
					)
				}
			}
			cycle.flushed++
			r.backoff.Reset()
			r.logOutcome(sequence, attempt, 0)

		case OutcomeRejected:
			// The control plane refused this record permanently, and a rejected
			// payload is never retried (AAP §0.14.1). Leaving it at the head of
			// the spool would re-send it on every cycle and hold every newer
			// record behind it, so it is dropped here and the cycle stops. The
			// drop count it carried stays pending: Ack above has released its
			// claim, so the next payload can carry those drops again, because
			// nothing accepted has reported them yet.
			if err := r.spool.Ack(1); err != nil {
				return cycle, fmt.Errorf("reporter: drop rejected spooled report sequence %d: %w", sequence, err)
			}
			r.logOutcome(sequence, attempt, r.nextBackoff(attempt.outcome))
			cycle.failure = &result
			return cycle, nil

		case OutcomeAuthFailure:
			// The record stays: rotating the token in the dashboard should drain
			// it. The credential refuses every request alike, so the live report
			// is not attempted either.
			r.logOutcome(sequence, attempt, r.nextBackoff(attempt.outcome))
			cycle.failure = &result
			cycle.blocksLive = true
			return cycle, nil

		default:
			// A transient failure: the record and everything after it stay in
			// the spool for the next cycle, which is the ordinary behaviour
			// during an outage or a storage error.
			r.logOutcome(sequence, attempt, r.nextBackoff(attempt.outcome))
			cycle.failure = &result
			cycle.blocksLive = true
			return cycle, nil
		}
	}
	return cycle, nil
}

// payloadSequence reads the sequence a stamped record carries, for log lines.
// A record this package spooled always has one; 0 means the field was absent or
// the record was corrupt, and is never a real sequence because they start at 1.
func payloadSequence(record []byte) int64 {
	var head struct {
		Sequence int64 `json:"sequence"`
	}
	if err := json.Unmarshal(record, &head); err != nil {
		return 0
	}
	return head.Sequence
}

// payloadDropped reads the drop count a stamped record carries, so the flush can
// acknowledge the drops the control plane has just been told about. A record
// this package spooled carries the field only when there was something to
// report; 0 means it was absent or the record was corrupt, and a negative value
// is read the same way because no count this package stamps is negative.
func payloadDropped(record []byte) int64 {
	var head struct {
		SpoolDropped int64 `json:"spool_dropped"`
	}
	if err := json.Unmarshal(record, &head); err != nil {
		return 0
	}
	if head.SpoolDropped < 0 {
		return 0
	}
	return head.SpoolDropped
}

// Close releases what the reporter holds for a shutdown that is already
// complete. It is idempotent and safe to call twice.
//
// There is nothing long-lived to flush: every report is durable the moment it is
// accepted by the control plane or appended to the spool, and the spool holds no
// open handle between operations. Close closes idle HTTP connections and marks
// the reporter closed, so a Report arriving after shutdown returns an error
// instead of writing to a spool the shutdown path believes it has released.
func (r *Reporter) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.httpClient != nil {
		r.httpClient.CloseIdleConnections()
	}
	return nil
}

// attempt is one delivery — one or two requests — in the form the classifier
// produced it, before the caller has decided what to do about it.
type attempt struct {
	outcome       Outcome
	status        int
	duplicate     bool
	attempts      int
	latency       time.Duration
	unreadableAck bool
	retryAfter    time.Duration
	code          string
	message       string
	cause         string
	offsetMS      int64
	hasOffset     bool
}

// deliver posts one payload and, when the control plane answers it partially,
// retries it once immediately (AAP §0.4.2: "partial failure — the report is
// retried once, then spooled"). The retry re-sends the same bytes, so it carries
// the same (host_id, sequence) and cannot be scored twice.
func (r *Reporter) deliver(ctx context.Context, body []byte, sequence int64) attempt {
	first := r.post(ctx, body)
	if first.outcome != OutcomePartial {
		return first
	}
	r.log().Debug("reporter: the report was only partially accepted; retrying it once",
		"sequence", sequence, "status", first.status, "code", first.code)
	second := r.post(ctx, body)
	second.attempts = 2
	second.latency += first.latency
	return second
}

// post performs one delivery attempt and classifies the response.
//
// The request carries the report as JSON with the host's credential, the host
// id header the control plane authenticates on and the announced content type
// (AAP §0.4.2). The response body is read through a 64 KiB limit and drained in
// full so the connection can be reused, and the Date header of a 2xx response is
// turned into a clock sample at the local instant closest to the moment the
// control plane wrote it.
//
// The transport never puts the agent token into an error text — it travels in
// the Authorization header, which no Go error repeats — and every text that
// reaches a log line or a returned error is bounded and redacted anyway.
func (r *Reporter) post(ctx context.Context, body []byte) attempt {
	started := time.Now()
	attemptCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, r.reportsURL, bytes.NewReader(body))
	if err != nil {
		// The URL was validated by New and the method and body are fixed, so a
		// request that cannot be built is a defect rather than a network state.
		// It is still reported as unreachable so the payload takes the spool path
		// instead of being lost.
		return attempt{
			outcome:  OutcomeUnreachable,
			attempts: 1,
			latency:  time.Since(started),
			cause:    "the report request could not be built",
		}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("X-Fleetview-Host-Id", r.hostID)

	resp, err := r.httpClient.Do(req)
	if err != nil {
		// A refused connection, a DNS failure, the ten-second timeout and a
		// cancelled context all land here, and each is transient from the
		// report's point of view: the caller spools it (AAP §0.4.2).
		return attempt{
			outcome:  OutcomeUnreachable,
			attempts: 1,
			latency:  time.Since(started),
			cause:    r.redactedText(err.Error(), maxErrorCauseBytes),
		}
	}
	defer func() { _ = resp.Body.Close() }()

	receivedAt := r.clock()
	got := attempt{status: resp.StatusCode, attempts: 1}
	if isSuccess(resp.StatusCode) {
		// The Date header is read for a 2xx only: a refusal carries no statement
		// about the fleet's clock, and this sample is what shifts the point
		// timestamps so a drifting host acquires no phantom gap (AAP §0.4.2).
		if backendAt, ok := parseBackendDate(resp.Header.Get("Date")); ok {
			got.offsetMS = clampOffset(backendAt.Sub(receivedAt).Truncate(time.Millisecond).Milliseconds())
			got.hasOffset = true
		}
	}

	preview, rerr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	got.latency = time.Since(started)
	if rerr != nil {
		// The status arrived but the body did not finish, so there is no
		// acknowledgement to read and the status family decides. A 2xx becomes
		// unreachable rather than accepted: spooling a report that may already
		// have been ingested costs one duplicate the control plane skips, while
		// accepting one that was not leaves a gap in the host's charts.
		got.cause = r.redactedText(rerr.Error(), maxErrorCauseBytes)
		got.outcome = classifyBodyless(resp.StatusCode)
		r.fillEnvelope(&got, preview)
		return got
	}

	switch {
	case isSuccess(resp.StatusCode):
		r.classifyAccept(&got, preview)
	case resp.StatusCode == http.StatusUnauthorized:
		got.outcome = OutcomeAuthFailure
		r.fillEnvelope(&got, preview)
	case resp.StatusCode >= 500:
		got.outcome = OutcomeServerError
		r.fillEnvelope(&got, preview)
	default:
		// Every other status — a 4xx the control plane answered with, and an
		// unexpected 3xx from a client that does not follow redirects — is a
		// permanent refusal of this payload (AAP §0.4.2, §0.14.1). A 429 falls
		// here by rule: the ingest ceiling is 10/min per host against a 2/min
		// cadence, so being told to slow down is a misconfiguration rather than
		// load, and the Retry-After it carries is logged for the operator.
		got.outcome = OutcomeRejected
		r.fillEnvelope(&got, preview)
		if resp.StatusCode == http.StatusTooManyRequests {
			got.retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), receivedAt)
		}
	}
	return got
}

// classifyAccept reads a 2xx body as the control plane's acknowledgement
// ({"accepted": bool, "duplicate": bool}), plus the error field AAP §0.4.2 names
// for a partial failure.
//
// A body that cannot be read as an acknowledgement is treated as an acceptance
// and logged at Warn: ingest is idempotent per (host_id, sequence), so a mistaken
// acceptance costs at most the evaluation of one report while a spurious retry
// would be deduplicated anyway, and neither is worth failing a report the
// control plane has almost certainly ingested.
func (r *Reporter) classifyAccept(got *attempt, body []byte) {
	var wire struct {
		Accepted  *bool           `json:"accepted"`
		Duplicate *bool           `json:"duplicate"`
		Error     json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &wire); err != nil || (wire.Accepted == nil && wire.Duplicate == nil) {
		got.outcome = OutcomeAccepted
		got.unreadableAck = true
		return
	}
	if hasJSONValue(wire.Error) {
		got.outcome = OutcomePartial
		code, message := decodeErrorValue(wire.Error)
		got.code = r.redactedText(code, maxErrorCodeBytes)
		got.message = r.redactedText(message, maxErrorMessageBytes)
		return
	}
	switch {
	case wire.Duplicate != nil && *wire.Duplicate:
		got.outcome = OutcomeDuplicate
		got.duplicate = true
	case wire.Accepted != nil && *wire.Accepted:
		got.outcome = OutcomeAccepted
	default:
		// A 2xx that neither accepted the report nor reported an error: the
		// control plane did not take it, so it is a partial failure and takes
		// the retry-once-then-spool path.
		got.outcome = OutcomePartial
	}
}

// errorEnvelope is the control plane's uniform error shape (AAP §0.14.1):
// {"error": {"code": "...", "message": "...", "details": {...}}}. Only code and
// message are kept: details can echo the report the agent submitted, and the
// agent's own log has to stay safe to paste.
type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// fillEnvelope records the control plane's error code and message from a
// failing response. A proxy's HTML error page, an empty body or a body that is
// not the envelope leaves both empty, and the log line then names the status
// alone rather than anything the body happened to say.
func (r *Reporter) fillEnvelope(got *attempt, body []byte) {
	var envelope errorEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return
	}
	if envelope.Error.Code == "" && envelope.Error.Message == "" {
		return
	}
	got.code = r.redactedText(envelope.Error.Code, maxErrorCodeBytes)
	got.message = r.redactedText(envelope.Error.Message, maxErrorMessageBytes)
}

// classifyBodyless decides how a response whose body never arrived counts.
func classifyBodyless(status int) Outcome {
	switch {
	case status == http.StatusUnauthorized:
		return OutcomeAuthFailure
	case status >= 500:
		return OutcomeServerError
	case status >= 400:
		return OutcomeRejected
	default:
		return OutcomeUnreachable
	}
}

// hasJSONValue reports whether a raw JSON value carries something: an absent
// field and a JSON null both count as nothing.
func hasJSONValue(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// decodeErrorValue reads the error field of a partial acknowledgement, which the
// control plane renders either as the envelope object or as a plain string.
func decodeErrorValue(raw json.RawMessage) (code, message string) {
	var envelope struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil {
		return envelope.Code, envelope.Message
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return "", text
	}
	return "", ""
}

// isSuccess reports whether status is a 2xx, the only family the control plane
// answers a report with on acceptance.
func isSuccess(status int) bool {
	return status >= http.StatusOK && status < http.StatusMultipleChoices
}

// parseBackendDate reads a response's Date header. A missing or unparsable
// header reports false, which leaves the previous clock offset untouched
// (AAP §0.4.2, "Clock handling").
func parseBackendDate(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	parsed, err := http.ParseTime(value)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

// clampOffset bounds an observed offset to what the control plane's
// hosts.clock_offset_ms column can hold (see clockOffsetLimitMS).
func clampOffset(ms int64) int64 {
	switch {
	case ms > clockOffsetLimitMS:
		return clockOffsetLimitMS
	case ms < -clockOffsetLimitMS:
		return -clockOffsetLimitMS
	default:
		return ms
	}
}

// parseRetryAfter reads the Retry-After header of a 429 for the log line. Both
// forms HTTP defines are accepted, a number of seconds and an HTTP date. The
// date is measured against now — the instant the response arrived, which the
// caller reads from the reporter's clock — rather than against the wall clock,
// so the wait is derived from the same instant as the response's clock sample
// and a host with a skewed clock still logs a wait it can honour (AAP §0.4.2,
// §0.14.2). A value that cannot be read, and a date that has already passed,
// are zero, which the log line simply leaves out.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if wait := when.Sub(now); wait > 0 {
			return wait
		}
	}
	return 0
}

// observeOffset folds one accepted response's clock sample into the smoothed
// value the next payload carries (AAP §0.4.2, "Clock handling").
//
// The first sample sets the value exactly, because there is nothing to smooth
// against yet. Every later sample moves it by a fixed fraction, so one skewed or
// proxy-rewritten Date header cannot stamp a sudden jump into every report, and
// the truncation to whole milliseconds keeps the value in the units the column
// stores. Liveness and alert windows never read this value: they use the
// backend's receipt time and breach counts, so a host with a fast clock cannot
// look alive while it is silent.
func (r *Reporter) observeOffset(got attempt) {
	if !got.hasOffset {
		return
	}
	if !r.hasClockOffset {
		r.clockOffsetMS = got.offsetMS
		r.hasClockOffset = true
		return
	}
	r.clockOffsetMS += int64(clockOffsetAlpha * float64(got.offsetMS-r.clockOffsetMS))
}

// nextBackoff advances the retry policy for an outcome that is not a success
// and returns the delay the following attempt would wait. The backoff is owned
// here and exposed only through behaviour: its delay is logged alongside the
// outcome and the report loop's own interval paces the next attempt.
func (r *Reporter) nextBackoff(outcome Outcome) time.Duration {
	switch outcome {
	case OutcomeAccepted, OutcomeDuplicate:
		r.backoff.Reset()
		return 0
	default:
		return r.backoff.Next()
	}
}

// spoolable reports whether an outcome leaves a payload worth keeping: a
// transient failure may succeed later, while a permanent refusal and a refused
// credential will not (AAP §0.4.2).
func spoolable(outcome Outcome) bool {
	switch outcome {
	case OutcomePartial, OutcomeUnreachable, OutcomeServerError:
		return true
	default:
		return false
	}
}

// logOutcome writes the one record an outcome earns. Every field is safe to
// paste: the sequence, the status, the attempt count, the control plane's
// bounded and redacted error code, the transport cause and the next backoff.
// The agent token is never among them.
func (r *Reporter) logOutcome(sequence int64, got attempt, next time.Duration) {
	switch got.outcome {
	case OutcomeAccepted:
		r.log().Debug("reporter: report accepted",
			"sequence", sequence, "status", got.status, "attempts", got.attempts)

	case OutcomeDuplicate:
		r.log().Debug("reporter: the report was already ingested; its evaluation was skipped",
			"sequence", sequence, "status", got.status, "attempts", got.attempts)

	case OutcomePartial:
		r.log().Warn("reporter: the report was only partially accepted and was spooled for a later attempt",
			"sequence", sequence, "status", got.status, "attempts", got.attempts,
			"code", got.code, "cause", got.cause, "next_backoff", next)

	case OutcomeUnreachable:
		r.log().Warn("reporter: the control plane could not be reached and the report was spooled",
			"sequence", sequence, "attempts", got.attempts,
			"cause", got.cause, "next_backoff", next)

	case OutcomeServerError:
		r.log().Warn("reporter: the control plane failed to accept the report and it was spooled",
			"sequence", sequence, "status", got.status, "attempts", got.attempts,
			"code", got.code, "next_backoff", next)

	case OutcomeRejected:
		r.log().Warn("reporter: the report was rejected and dropped; it will not be retried",
			"sequence", sequence, "status", got.status, "attempts", got.attempts,
			"code", got.code, "message", got.message, "retry_after", got.retryAfter)

	case OutcomeAuthFailure:
		r.log().Error("reporter: the agent token was rejected; rotate it in the dashboard",
			"host_id", r.hostID, "sequence", sequence, "status", got.status,
			"attempts", got.attempts, "code", got.code, "message", got.message, "next_backoff", next)
	}
}

// clock returns the reporter's clock, falling back to the wall clock so a
// Reporter assembled without New still reports a time instead of calling a nil
// function.
func (r *Reporter) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// log returns the reporter's logger, falling back to the default one for the
// same reason clock falls back to the wall clock.
func (r *Reporter) log() *slog.Logger {
	if r.logger != nil {
		return r.logger
	}
	return slog.Default()
}

// RedactToken removes the agent token from text that came from outside this
// package, so a control-plane message or a proxy's error page that echoed a
// header can never put the credential into the agent's log or into a returned
// error (AAP §0.14.1: agent logs are always safe to paste).
//
// It is the one token-scrubbing rule the agent's packages share: the reporter
// applies it to every response-derived string it logs, and internal/tailer
// applies the same call to the text it logs from its own outbound requests, so
// neither a control-plane message nor a proxy's error page can put the
// credential into the agent's log whichever package writes the record. An empty
// token scrubs nothing, because there is no secret to look for, and text that
// does not carry the token is returned unchanged.
func RedactToken(token, text string) string {
	if token == "" || !strings.Contains(text, token) {
		return text
	}
	return strings.ReplaceAll(text, token, "[redacted]")
}

// redact removes the agent token from text that came from outside this package,
// so a control-plane message or a proxy's error page that echoed a header can
// never put the credential into the agent's log or into a returned error
// (AAP §0.14.1: agent logs are always safe to paste). The rule itself is
// RedactToken, which internal/tailer applies to its own outbound-derived text,
// so both packages scrub the credential the same way.
func (r *Reporter) redact(text string) string {
	return RedactToken(r.token, text)
}

// redactedText removes the agent token from text and then bounds it to limit
// bytes: the one rendering every response-derived string takes on its way into
// a log record or into a returned error's fields.
//
// The redaction runs first and the bound is applied last. A credential sitting
// across the cut would otherwise survive as a prefix of itself — cutting the
// text to limit bytes truncates the token mid-value, so it is no longer a
// whole-token match for RedactToken — and a prefix of a 32-byte token is still
// a secret. The bound is applied last, so the result stays inside the limit even
// when the replacement lengthens the text.
func (r *Reporter) redactedText(text string, limit int) string {
	return capText(r.redact(text), limit)
}

// SafeError renders err for an agent log line: with the agent token removed
// and bounded to maxErrorCauseBytes, which is the bound and the redaction the
// reporter's own ERROR records apply to the error text they log.
//
// Report's returned error keeps its complete text for a caller that inspects
// it, and that text names paths under the state directory and filesystem
// details from outside this package, so it can run to hundreds of bytes and can
// carry the credential when the path does. The report loop logs the returned
// error, and this is the rendering that log line takes: a filesystem message or
// path that carries the agent token cannot reach stderr unbounded or in the
// clear (AAP §0.14.1: agent logs are always safe to paste). A nil error renders
// as the empty string. A Reporter assembled without New has no token to scrub,
// so it still bounds the text rather than panicking, the way clock and log fall
// back to their defaults.
//
// The rendering itself is SafeErrorText, which scrubs the token before the text
// is bounded, and the bound is applied last: a credential sitting across the cut
// would otherwise survive as a prefix of itself, because a cut token is no
// longer a match for RedactToken — and a prefix of a 32-byte token is still a
// secret. Bounding the redacted text keeps the result inside maxErrorCauseBytes
// even when a replacement lengthens it.
func (r *Reporter) SafeError(err error) string {
	if r == nil {
		return SafeErrorText("", err)
	}
	return SafeErrorText(r.token, err)
}

// SafeErrorText renders err for an agent log line: with the agent token removed
// and the text bounded to maxErrorCauseBytes, which is the bound and the
// redaction the reporter's own ERROR records apply to the error text they log.
//
// It is the rendering every agent error log attribute takes, so an error that
// names a path under the state directory or repeats text from outside the agent
// reaches stderr neither in the clear nor unbounded (AAP §0.14.1: agent logs are
// always safe to paste). A nil error renders as the empty string.
//
// The token is scrubbed before the text is bounded, for the same reason
// redactedText orders it that way: a credential sitting across the cut would
// otherwise survive as a prefix of itself, because a cut token is no longer a
// match for RedactToken — and a prefix of a 32-byte token is still a secret.
// Bounding the redacted text keeps the result inside maxErrorCauseBytes even
// when a replacement lengthens it. A caller that has no token yet passes "": it
// then scrubs nothing and still gets the bound.
func SafeErrorText(token string, err error) string {
	if err == nil {
		return ""
	}
	return capText(RedactToken(token, err.Error()), maxErrorCauseBytes)
}

// capText bounds text that came from outside the agent. The cut lands on a rune
// boundary — 0xc0 is the two-bit prefix of a UTF-8 continuation byte — so the
// result is still valid text, and the ellipsis marks it as truncated rather than
// silently shorter.
func capText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	cut := limit
	for cut > 0 && text[cut]&0xc0 == 0x80 {
		cut--
	}
	return text[:cut] + "..."
}
