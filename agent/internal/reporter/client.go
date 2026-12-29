// Package reporter ships the agent's reports to the control plane, keeps the
// reports it could not deliver in a bounded on-disk spool, and owns the two
// values only the transport can know: the host's monotonic report sequence and
// the smoothed clock offset every report carries (AAP §0.4.2, §0.7.1).
//
// The package is split by responsibility. client.go is the HTTP transport, the
// outcome classification and the sequence counter; spool.go is the bounded
// NDJSON queue with its drop accounting; backoff.go is the retry policy the
// agent's loops share.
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
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/fleetview/fleetview/agent/internal/collector"
)

const (
	// reportSchemaVersion is the schema version every stamped report carries.
	// The control plane accepts only the versions in SUPPORTED_SCHEMA_VERSIONS,
	// which is {1} (backend/app/schemas/agent.py), and refuses any other
	// (AAP §0.4.2).
	reportSchemaVersion = 1

	// reportsPath is the ingest endpoint a report is posted to. The backend
	// mounts its agent router under /api/v1 and answers this path 202 Accepted
	// (AAP §0.4.2).
	reportsPath = "/api/v1/agent/reports"

	// requestTimeout is the ten-second budget of one delivery attempt: it is
	// the timeout of the default HTTP client and the bound of each attempt's
	// context, because a slow response takes the same spool path as a refused
	// connection (AAP §0.4.2: "slow response — a 10s request timeout produces
	// the same spool path").
	requestTimeout = 10 * time.Second

	// maxResponseBytes bounds how much of a response body is read into memory.
	// A 202 acknowledgement is two booleans and an error envelope is a few
	// hundred bytes, so the limit sits far above anything the control plane
	// sends; it guards against a misdirected backend or a proxy answering with
	// something enormous. Whatever lies beyond the limit is drained and
	// discarded so the connection can still go back to the pool.
	maxResponseBytes = 64 << 10

	// defaultMaxDrain bounds how many spooled reports one accepted report
	// replays. A recovery flush is capped so that an agent coming back after a
	// long outage cannot itself overload the control plane (AAP §0.4.2: "at a
	// bounded rate so recovery cannot itself overload the control plane").
	defaultMaxDrain = 8

	// sequenceFileName is the file inside state_dir that holds the next report
	// sequence number. It is JSON — {"next_sequence": N} — so an operator can
	// read it, and it is written before a report carrying the previous number
	// is first attempted.
	sequenceFileName = "report-sequence.json"

	// sequenceTempName is the temporary file the sequence file is built in and
	// renamed from, so a process killed mid-write leaves the previous number
	// rather than half of one. It sits beside the live file, which keeps the
	// rename atomic within the state directory, and the next write truncates
	// it, so a leftover from a killed process is never litter that needs
	// collecting.
	sequenceTempName = "report-sequence.json.tmp"

	// stateDirMode keeps the state directory private to the agent's user and
	// its group, so an operator can inspect the agent's state without being
	// able to change it; the spool tightens its own files to 0600.
	stateDirMode os.FileMode = 0o750

	// stateFileMode keeps the sequence file unreadable to anyone but the
	// agent's user: it is the only place the report position is recorded.
	stateFileMode os.FileMode = 0o600

	// The bounds on text that came from a failing response and is carried into
	// an error or a log line. The code is a short stable identifier, the
	// message is free text the control plane composed and the cause is a
	// transport error's text; all three are capped so a response cannot become
	// the agent's own log (AAP §0.14.1).
	maxErrorCodeBytes    = 64
	maxErrorMessageBytes = 160
	maxErrorCauseBytes   = 200

	// clockOffsetDivisor is the denominator of the exponential moving average
	// the clock offset is smoothed with: one accepted response moves the
	// reported offset a quarter of the way toward what it measured.
	clockOffsetDivisor = 4

	// clockOffsetLimitMS is the largest magnitude the clock offset may take.
	// The control plane stores it in hosts.clock_offset_ms, a 32-bit integer
	// column (backend/app/db/models.py), and ingest writes the reported value
	// verbatim, so an unbounded value from a Date header set by a misconfigured
	// proxy or a host whose clock is years off would fail to store and every
	// report after it would be refused. Clamping keeps the reports flowing: a
	// host that far out has a broken clock rather than a skew.
	clockOffsetLimitMS int64 = 1<<31 - 1
)

// ClientOptions is everything a Client needs to run. BackendURL, HostID, Token
// and StateDir are required and validated by NewClient; every other field has
// a documented default for its zero value, so an Options literal carries only
// what it changes.
type ClientOptions struct {
	// BackendURL is the control plane's base URL, e.g. http://backend:8000.
	// Reports go to its /api/v1/agent/reports path. It must parse as an http
	// or https URL with a host.
	BackendURL string
	// HostID is the ULID the control plane issued for this host. It is sent as
	// X-Fleetview-Host-Id and stamped into every report.
	HostID string
	// Token is the per-host agent credential, sent as a Bearer token. It is
	// never logged, never formatted into an error, never stamped into a report
	// and never spooled: a report carries the host id, not the credential.
	Token string
	// AgentVersion is the binary version stamped into every report.
	AgentVersion string
	// StateDir holds the spool and the persisted sequence counter. The
	// directory is created (0750) when it is absent, and a directory that
	// cannot be created or written is an error.
	StateDir string
	// SpoolMaxBytes caps the on-disk spool. Zero or less selects
	// DefaultSpoolMaxBytes (64 MB, AAP §0.1.1 N2).
	SpoolMaxBytes int64
	// HTTPClient carries out the report requests. A nil client becomes one with
	// a ten-second timeout.
	HTTPClient *http.Client
	// Logger receives the client's records. Nil selects slog.Default().
	Logger *slog.Logger
	// Now is the clock the client reads to derive the clock offset from the
	// backend's Date header. Nil selects time.Now; a test injects one so no
	// assertion depends on the wall clock.
	Now func() time.Time
	// MaxDrain bounds how many spooled reports one accepted report replays, so
	// a recovery flush cannot overload the control plane (AAP §0.4.2). Zero or
	// less selects 8.
	MaxDrain int
}

// Result classifies one Report call's outcome. Every outcome sets exactly one
// flag, except an accepted duplicate, which sets both Accepted and Duplicate.
type Result struct {
	// Accepted reports that the control plane answered 202 Accepted for the
	// report this call carried.
	Accepted bool
	// Duplicate reports that the control plane had already seen this report's
	// sequence: evaluation was skipped and its samples were still written.
	Duplicate bool
	// Spooled reports that the report could not be delivered now and was
	// appended to the bounded spool for a later attempt. The caller logs it and
	// keeps running.
	Spooled bool
	// Rejected reports that the control plane refused the report permanently —
	// a 4xx other than 429 and the authentication refusals — and it was
	// dropped. A rejected report is never retried (AAP §0.14.1).
	Rejected bool
}

// Client posts reports to the control plane and owns the agent's report
// durability: the persisted sequence counter, the bounded spool and the
// smoothed clock offset.
//
// A Client is safe to call from one goroutine at a time; an internal mutex
// serialises Report so the sequence counter, the spool replay and the clock
// offset cannot interleave even if a caller shares one Client between
// goroutines.
type Client struct {
	mu sync.Mutex

	opts   ClientOptions
	client *http.Client
	logger *slog.Logger
	now    func() time.Time

	reportsURL   string
	sequencePath string
	spool        *Spool
	maxDrain     int

	nextSequence  int64
	clockOffsetMS int64
}

// NewClient validates the options, creates the state directory when it is
// absent, opens the spool and loads the persisted sequence counter.
//
// A state directory that cannot be created or written, a spool that cannot be
// opened and a sequence file that is corrupt are all errors: the client cannot
// send a report whose durability it cannot guarantee. A missing sequence file
// is the normal first start and means the sequence begins at 1.
func NewClient(opts ClientOptions) (*Client, error) {
	opts.BackendURL = strings.TrimSpace(opts.BackendURL)
	parsed, err := url.Parse(opts.BackendURL)
	if err != nil {
		return nil, fmt.Errorf("reporter: backend URL %q: %w", opts.BackendURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("reporter: backend URL %q must be an http or https URL", opts.BackendURL)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("reporter: backend URL %q has no host", opts.BackendURL)
	}
	if opts.HostID == "" {
		return nil, errors.New("reporter: host id is required")
	}
	if opts.Token == "" {
		return nil, errors.New("reporter: agent token is required")
	}
	for _, r := range opts.Token {
		// The token travels in an HTTP header value, which cannot carry a
		// control character, a space or a DEL. The offending value is never
		// echoed into the error.
		if r <= ' ' || r == 0x7f {
			return nil, errors.New("reporter: agent token contains a character that is not valid in a header value")
		}
	}
	if strings.TrimSpace(opts.StateDir) == "" {
		return nil, errors.New("reporter: state directory is required")
	}

	reportsURL := strings.TrimRight(opts.BackendURL, "/") + reportsPath
	if _, err := url.Parse(reportsURL); err != nil {
		return nil, fmt.Errorf("reporter: report URL %q: %w", reportsURL, err)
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
	maxDrain := opts.MaxDrain
	if maxDrain <= 0 {
		maxDrain = defaultMaxDrain
	}

	if err := os.MkdirAll(opts.StateDir, stateDirMode); err != nil {
		return nil, fmt.Errorf("reporter: create state directory %s: %w", opts.StateDir, err)
	}
	info, err := os.Stat(opts.StateDir)
	if err != nil {
		return nil, fmt.Errorf("reporter: inspect state directory %s: %w", opts.StateDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("reporter: state directory %s is not a directory", opts.StateDir)
	}

	spool, err := OpenSpool(opts.StateDir, opts.SpoolMaxBytes)
	if err != nil {
		return nil, fmt.Errorf("reporter: state directory %s: %w", opts.StateDir, err)
	}

	sequencePath := filepath.Join(opts.StateDir, sequenceFileName)
	nextSequence, err := loadSequence(sequencePath)
	if err != nil {
		return nil, err
	}

	return &Client{
		opts:         opts,
		client:       opts.HTTPClient,
		logger:       opts.Logger,
		now:          opts.Now,
		reportsURL:   reportsURL,
		sequencePath: sequencePath,
		spool:        spool,
		maxDrain:     maxDrain,
		nextSequence: nextSequence,
	}, nil
}

// Report stamps the reporter-owned fields on a copy of snap, posts it to the
// control plane and classifies the outcome.
//
// The caller's snapshot is never modified: the collector owns CollectedAt,
// IntervalSeconds, Metrics, Inventory and Services, and the reporter stamps
// SchemaVersion, HostID, Sequence, ClockOffsetMS, AgentVersion and SpoolDropped
// at send time (internal/collector's package doc records the split).
//
// A 202 answer is an acceptance: its acknowledgement gives Duplicate, its Date
// header updates the smoothed clock offset reported on the next payload, the
// spool's drop count the report carried is acknowledged, and up to MaxDrain
// spooled reports are replayed oldest first. A 429, any 5xx, a timeout and a
// connection failure append the stamped report to the spool and return
// (Result{Spooled: true}, nil), so the caller keeps running and the next cycle
// tries again. A 401 or 403 returns an error naming the status and the
// control plane's error code and spools nothing: the credential is refused and
// retrying it would only count towards the revocation of the token. Any other
// 4xx is permanent — 422 validation_error is the sample rejection AAP §0.4.2
// names — and returns (Result{Rejected: true}, error) without spooling.
//
// The sequence is persisted before the report carrying the previous number is
// first attempted, so a crash can at worst burn a number and can never reuse
// one. An error the replay of the spool returns arrives with the live report's
// Result, which describes the report this call carried and stands on its own.
// Report is safe to call from one goroutine at a time.
func (c *Client) Report(ctx context.Context, snap collector.Snapshot) (Result, error) {
	if ctx == nil {
		return Result{}, errors.New("reporter: report: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Result{}, fmt.Errorf("reporter: report: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	sequence := c.nextSequence
	spoolDropped := c.spool.PendingDropped()
	body, err := json.Marshal(stamp(snap, reportStamp{
		hostID:        c.opts.HostID,
		agentVersion:  c.opts.AgentVersion,
		sequence:      sequence,
		clockOffsetMS: c.clockOffsetMS,
		spoolDropped:  spoolDropped,
	}))
	if err != nil {
		return Result{}, fmt.Errorf("reporter: encode report sequence %d: %w", sequence, err)
	}

	if err := c.advanceSequence(sequence + 1); err != nil {
		return Result{}, err
	}

	attempt, err := c.deliver(ctx, body, sequence)
	if err != nil {
		return Result{}, err
	}

	subject := fmt.Sprintf("report sequence %d", sequence)
	switch attempt.class {
	case classAccepted:
		result := Result{Accepted: true, Duplicate: attempt.ack.Duplicate}
		if attempt.hasOffset {
			c.observeClockOffset(attempt.offsetMS)
		}
		if spoolDropped > 0 {
			// The accepted report carried spoolDropped, so those drops are now
			// spoken for. A count that cannot be persisted is a warning rather
			// than a delivery failure: the report itself was accepted, and the
			// worst case is that the same count is reported once more after a
			// restart.
			if aerr := c.spool.AckDropped(spoolDropped); aerr != nil {
				c.log().Warn("reporter: the accepted report's spool drop count could not be persisted",
					"sequence", sequence, "error", c.redact(capText(aerr.Error(), maxErrorCauseBytes)))
			}
		}
		c.log().Debug("reporter: report accepted", "sequence", sequence, "duplicate", attempt.ack.Duplicate)
		if rerr := c.replaySpool(ctx); rerr != nil {
			return result, rerr
		}
		return result, nil

	case classPartialFailure, classTransient:
		return c.spoolReport(body, sequence, attempt)

	case classUnauthorised:
		c.log().Debug("reporter: agent credentials refused", "sequence", sequence, "status", attempt.status, "code", c.envelopeCode(attempt))
		return Result{}, c.refusalError(subject, "refused", attempt, "the agent credentials were not accepted")

	case classRejected:
		c.log().Debug("reporter: report rejected", "sequence", sequence, "status", attempt.status, "code", c.envelopeCode(attempt))
		return Result{Rejected: true}, c.refusalError(subject, "rejected", attempt, "the report was refused permanently and dropped")

	case classBadAck:
		c.log().Debug("reporter: unreadable acknowledgement", "sequence", sequence, "status", attempt.status)
		return Result{}, c.badAckError(subject, attempt)

	default:
		return Result{}, fmt.Errorf("reporter: %s: unrecognised delivery outcome", subject)
	}
}

// reportStamp is the reporter-owned half of one report.
type reportStamp struct {
	hostID        string
	agentVersion  string
	sequence      int64
	clockOffsetMS int64
	spoolDropped  int64
}

// stamp returns a copy of snap carrying the reporter-owned fields. Only the
// scalar fields are overwritten, on the copy the caller's value was passed as,
// so the caller's snapshot and every slice it shares with the copy are
// untouched.
func stamp(snap collector.Snapshot, st reportStamp) collector.Snapshot {
	snap.SchemaVersion = reportSchemaVersion
	snap.HostID = st.hostID
	snap.Sequence = st.sequence
	snap.ClockOffsetMS = st.clockOffsetMS
	snap.AgentVersion = st.agentVersion
	snap.SpoolDropped = st.spoolDropped
	return snap
}

// sequenceRecord is the on-disk shape of <state_dir>/report-sequence.json: the
// next sequence number the agent will stamp on a report.
type sequenceRecord struct {
	NextSequence int64 `json:"next_sequence"`
}

// loadSequence reads the next sequence number from path. A missing file means
// no report has been sent yet, so the counter starts at 1.
//
// A file that cannot be read, holds no valid JSON or names a sequence below 1
// is an error naming the path. Resetting a damaged counter to 1 would make the
// control plane treat the first reports after the restart as duplicates and
// skip their evaluation — reports are idempotent on (host_id, sequence)
// (AAP §0.4.2) — so a corrupt counter fails startup instead of silently
// rewinding.
func loadSequence(path string) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 1, nil
		}
		return 0, fmt.Errorf("reporter: read sequence file %s: %w", path, err)
	}
	var record sequenceRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return 0, fmt.Errorf("reporter: sequence file %s is corrupt: %w", path, err)
	}
	if record.NextSequence < 1 {
		return 0, fmt.Errorf("reporter: sequence file %s holds an invalid sequence %d: the next sequence must be at least 1",
			path, record.NextSequence)
	}
	return record.NextSequence, nil
}

// advanceSequence reserves next as the sequence the following report will
// carry. It is persisted before the report for the previous sequence is
// attempted, so a crash mid-send can at worst burn a number and can never
// reuse one: a reused sequence reads as a duplicate at the control plane and
// its evaluation is skipped (AAP §0.4.2).
func (c *Client) advanceSequence(next int64) error {
	if err := c.persistSequence(next); err != nil {
		return err
	}
	c.nextSequence = next
	return nil
}

// persistSequence writes the next sequence number through a temporary file
// renamed into place, so a process killed mid-write leaves the previous number
// rather than half of one. There is no fsync, for the reason spool.go gives for
// its own writes: the failure this has to survive is a killed process, not a
// power cut, and the page cache outlives the process.
func (c *Client) persistSequence(next int64) error {
	data, err := json.Marshal(sequenceRecord{NextSequence: next})
	if err != nil {
		return fmt.Errorf("reporter: encode sequence file %s: %w", c.sequencePath, err)
	}
	temp := filepath.Join(c.opts.StateDir, sequenceTempName)
	if err := os.WriteFile(temp, data, stateFileMode); err != nil {
		return fmt.Errorf("reporter: write sequence file %s: %w", temp, err)
	}
	if err := os.Rename(temp, c.sequencePath); err != nil {
		if rerr := os.Remove(temp); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return fmt.Errorf("reporter: replace sequence file %s: %w (cleanup: %v)", c.sequencePath, err, rerr)
		}
		return fmt.Errorf("reporter: replace sequence file %s: %w", c.sequencePath, err)
	}
	return nil
}

// reportAck is the 202 body of POST /api/v1/agent/reports:
// {"accepted": bool, "duplicate": bool} (backend/app/schemas/agent.ReportAck).
//
// The error field is not part of that schema; it is read because AAP §0.4.2
// names a partial failure — a 202 carrying an error field — whose report is
// retried once and then spooled.
type reportAck struct {
	Accepted  bool
	Duplicate bool
	Error     json.RawMessage
}

// hasError reports whether the acknowledgement carried an error field with a
// value: an absent field and a JSON null both count as none.
func (a reportAck) hasError() bool {
	trimmed := bytes.TrimSpace(a.Error)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// parseReportAck decodes a 202 body. A body that is not JSON, or that carries
// no accepted/duplicate pair, is an error: an unreadable acknowledgement is not
// a silent success.
func parseReportAck(body []byte) (reportAck, error) {
	var wire struct {
		Accepted  *bool           `json:"accepted"`
		Duplicate *bool           `json:"duplicate"`
		Error     json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return reportAck{}, fmt.Errorf("the 202 body is not a JSON acknowledgement: %w", err)
	}
	if wire.Accepted == nil || wire.Duplicate == nil {
		return reportAck{}, errors.New("the 202 body carries no accepted/duplicate pair")
	}
	return reportAck{Accepted: *wire.Accepted, Duplicate: *wire.Duplicate, Error: wire.Error}, nil
}

// errorEnvelope is the control plane's uniform error shape (AAP §0.14.1):
// {"error": {"code": "...", "message": "...", "details": {...}}}. Only code
// and message are kept: details can echo the report the agent submitted, and
// the agent's own log has to stay safe to paste.
type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// responseClass is how one attempt's answer from the control plane reads for
// the report's delivery.
type responseClass int

const (
	// classAccepted is a 202 whose acknowledgement accepted the report.
	classAccepted responseClass = iota

	// classPartialFailure is a 202 whose acknowledgement did not accept the
	// report or carried an error field: AAP §0.4.2's "partial failure
	// (accepted with an error field)", which is retried once and then spooled.
	classPartialFailure

	// classTransient is a 429, any 5xx, an unexpected status or a transport
	// failure including the request timeout: the report takes the spool path.
	classTransient

	// classUnauthorised is a 401 or 403: the credential was refused. It is not
	// spooled, because a retry with the same token cannot succeed.
	classUnauthorised

	// classRejected is any other 4xx: the report was refused permanently and
	// is dropped rather than retried (AAP §0.14.1).
	classRejected

	// classBadAck is a 202 whose body is not an acknowledgement at all.
	classBadAck
)

// attemptResult is everything one delivery attempt told the client: the class
// the answer falls into, the status, the decoded acknowledgement or error
// envelope when there was one, and the clock offset the Date header measured.
type attemptResult struct {
	class       responseClass
	status      int
	ack         reportAck
	envelope    errorEnvelope
	hasEnvelope bool
	offsetMS    int64
	hasOffset   bool
	cause       string
}

// deliver posts body once, retrying once when the control plane answers 202
// without accepting the report (AAP §0.4.2: "partial failure (accepted with an
// error field) — the report is retried once, then spooled"). It returns the
// final attempt; the caller classifies that one.
//
// The error is non-nil only when a request could not be built at all, which
// NewClient's URL validation makes a defect rather than an expected outcome.
func (c *Client) deliver(ctx context.Context, body []byte, sequence int64) (attemptResult, error) {
	first, err := c.post(ctx, body)
	if err != nil {
		return attemptResult{}, err
	}
	if first.class != classPartialFailure {
		return first, nil
	}
	c.log().Debug("reporter: report partially accepted; retrying once",
		"sequence", sequence, "status", first.status, "code", c.envelopeCode(first))
	second, err := c.post(ctx, body)
	if err != nil {
		return attemptResult{}, err
	}
	return second, nil
}

// post performs one delivery attempt and classifies the response.
//
// The request carries the report as JSON with the host's credential, the host
// id header the control plane authenticates on and the announced content type
// (AAP §0.4.2). The response body is read through a 64 KiB limit and drained
// in full so the connection can be reused, and the Date header is turned into
// an observed clock offset as soon as the response arrives, which is the local
// instant closest to the moment the control plane wrote it.
//
// The transport never puts the agent token into an error text — it travels in
// the Authorization header, which no Go error repeats — and every text that
// reaches a record or a returned error is redacted and bounded anyway.
func (c *Client) post(ctx context.Context, body []byte) (attemptResult, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, c.reportsURL, bytes.NewReader(body))
	if err != nil {
		return attemptResult{}, fmt.Errorf("reporter: build report request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.opts.Token)
	req.Header.Set("X-Fleetview-Host-Id", c.opts.HostID)

	resp, err := c.client.Do(req)
	if err != nil {
		// A refused connection, a DNS failure, the ten-second timeout and a
		// cancelled context all land here: transient from the report's point of
		// view, so the caller spools it (AAP §0.4.2).
		return attemptResult{
			class: classTransient,
			cause: c.redact(capText(err.Error(), maxErrorCauseBytes)),
		}, nil
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	receivedAt := c.clock()
	attempt := attemptResult{status: resp.StatusCode}
	if backendAt, ok := parseBackendDate(resp.Header.Get("Date")); ok {
		attempt.offsetMS = clampOffset(backendAt.Sub(receivedAt).Truncate(time.Millisecond).Milliseconds())
		attempt.hasOffset = true
	}

	preview, rerr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	if rerr != nil {
		return attemptResult{
			class:  classTransient,
			status: resp.StatusCode,
			cause:  c.redact(capText(rerr.Error(), maxErrorCauseBytes)),
		}, nil
	}

	switch {
	case resp.StatusCode == http.StatusAccepted:
		ack, perr := parseReportAck(preview)
		if perr != nil {
			attempt.class = classBadAck
			attempt.cause = perr.Error()
			return attempt, nil
		}
		attempt.ack = ack
		if !ack.Accepted || ack.hasError() {
			attempt.class = classPartialFailure
			return attempt, nil
		}
		attempt.class = classAccepted

	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		attempt.class = classUnauthorised
		attempt.fillEnvelope(preview)

	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		attempt.class = classTransient
		attempt.fillEnvelope(preview)

	case resp.StatusCode >= 400:
		attempt.class = classRejected
		attempt.fillEnvelope(preview)

	default:
		// Any other status — a 2xx other than 202, or a 3xx from a client that
		// does not follow redirects — is neither the documented acceptance nor
		// a refusal, so the report takes the transient path rather than being
		// dropped.
		attempt.class = classTransient
		attempt.fillEnvelope(preview)
	}
	return attempt, nil
}

// fillEnvelope decodes the uniform error envelope out of a failing response's
// bounded preview. A proxy's HTML error page, an empty body or a body that is
// not the envelope leaves hasEnvelope false, and the error text then names the
// status alone rather than anything the body happened to say.
func (a *attemptResult) fillEnvelope(body []byte) {
	var envelope errorEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return
	}
	if envelope.Error.Code == "" && envelope.Error.Message == "" {
		return
	}
	a.envelope = envelope
	a.hasEnvelope = true
}

// spoolReport appends the stamped report to the bounded spool for a later
// attempt. A spool that cannot take the record — a failing disk, or a report
// larger than the whole spool — returns an error, because the report is then
// genuinely lost and the caller has to see it.
func (c *Client) spoolReport(body []byte, sequence int64, attempt attemptResult) (Result, error) {
	if err := c.spool.Append(body); err != nil {
		return Result{}, fmt.Errorf("reporter: spool report sequence %d: %w", sequence, err)
	}
	c.log().Debug("reporter: report spooled for a later attempt",
		"sequence", sequence, "status", attempt.status, "cause", c.attemptSummary(attempt), "spool_len", c.spool.Len())
	return Result{Spooled: true}, nil
}

// replaySpool sends up to maxDrain spooled reports, oldest first, after the
// live report was accepted.
//
// Each record is sent verbatim — its own stamped sequence and fields — so the
// control plane recognises it as the report it is and deduplicates a retry by
// (host_id, sequence) rather than scoring it twice (AAP §0.4.2, §0.3.3). A
// record leaves the spool only once the control plane has accepted it: Peek,
// send, then Ack one record, so a failure halfway through the flush loses
// nothing.
//
// The flush stops at the first report the control plane did not accept. A
// transient or partial failure ends the flush and returns nil: the records stay
// queued for the next cycle, which is the ordinary behaviour during an outage
// or a rate limit. What is returned as an error is what the operator has to
// see: an authentication refusal, a malformed acknowledgement, or a spooled
// report the control plane refused permanently. A permanently rejected record
// is also removed from the spool as it is refused — AAP §0.14.1 says a
// rejected 4xx request is never retried, and a record left in place would be
// retried on every later cycle and block every newer report behind it.
func (c *Client) replaySpool(ctx context.Context) error {
	records, err := c.spool.Peek(c.maxDrain)
	if err != nil {
		return fmt.Errorf("reporter: read the spool: %w", err)
	}
	for i, record := range records {
		if cerr := ctx.Err(); cerr != nil {
			c.log().Debug("reporter: spool replay stopped by the context",
				"replayed", i, "remaining", c.spool.Len())
			return nil
		}
		sequence, hasSequence := recordSequence(record)
		subject := recordSubject(sequence, hasSequence, i+1)
		attempt, err := c.deliver(ctx, record, sequence)
		if err != nil {
			return fmt.Errorf("reporter: replay %s: %w", subject, err)
		}
		switch attempt.class {
		case classAccepted:
			if aerr := c.spool.Ack(1); aerr != nil {
				return fmt.Errorf("reporter: acknowledge %s: %w", subject, aerr)
			}
			if attempt.hasOffset {
				c.observeClockOffset(attempt.offsetMS)
			}
			c.log().Debug("reporter: spooled report replayed",
				"sequence", sequence, "duplicate", attempt.ack.Duplicate, "remaining", c.spool.Len())

		case classTransient, classPartialFailure:
			c.log().Debug("reporter: spool replay stopped; the control plane did not accept the next spooled report",
				"sequence", sequence, "status", attempt.status, "cause", c.attemptSummary(attempt), "remaining", c.spool.Len())
			return nil

		case classUnauthorised:
			return c.refusalError(subject, "refused", attempt,
				"the agent credentials were not accepted; the spooled reports stay queued")

		case classRejected:
			if aerr := c.spool.Ack(1); aerr != nil {
				return fmt.Errorf("reporter: drop %s: %w", subject, aerr)
			}
			return c.refusalError(subject, "rejected", attempt,
				"the spooled report was refused permanently and dropped from the spool")

		case classBadAck:
			return c.badAckError(subject, attempt)

		default:
			return fmt.Errorf("reporter: %s: unrecognised delivery outcome", subject)
		}
	}
	return nil
}

// recordSequence reads the sequence a spooled record carries, for log lines and
// error messages. A record the spool hands back is a report this package
// stamped, so the field is normally there; a record without one is named by
// its position in the spool instead.
func recordSequence(record []byte) (int64, bool) {
	var head struct {
		Sequence *int64 `json:"sequence"`
	}
	if err := json.Unmarshal(record, &head); err != nil || head.Sequence == nil {
		return 0, false
	}
	return *head.Sequence, true
}

// recordSubject names a spooled record in a log line or an error: by its
// sequence when the record carries one, and by its position in the spool when
// it does not.
func recordSubject(sequence int64, hasSequence bool, position int) string {
	if hasSequence {
		return fmt.Sprintf("spooled report sequence %d", sequence)
	}
	return fmt.Sprintf("spooled report at position %d", position)
}

// parseBackendDate reads the Date header of a response. A missing or
// unparsable header reports false, which keeps the previous clock offset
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

// observeClockOffset folds one accepted response's observed offset into the
// smoothed value the next report carries (AAP §0.4.2, "Clock handling").
//
// The smoothing is an integer exponential moving average:
//
//	new = old + (observed - old)/4
//
// with old zero before the first accepted response. One response therefore
// moves the reported offset a quarter of the way, which stops a single skewed
// or proxy-rewritten Date header from stamping a sudden jump into every
// report, and the division truncates toward zero so the value stays in whole
// milliseconds. A missing or unparsable Date header never reaches here: the
// previous value is kept.
func (c *Client) observeClockOffset(observedMS int64) {
	c.clockOffsetMS += (observedMS - c.clockOffsetMS) / clockOffsetDivisor
}

// refusalError renders a refusal from the control plane: the status, the
// uniform envelope's code and bounded message when the body carried one, and
// what the agent did with the report. The agent token never appears in the
// text: the envelope is the only server-supplied text used, and it is redacted
// as well as bounded.
func (c *Client) refusalError(subject, verb string, attempt attemptResult, consequence string) error {
	return fmt.Errorf("reporter: %s %s: %s%s (%s)",
		subject, verb, c.statusText(attempt.status), c.envelopeDetail(attempt), consequence)
}

// badAckError renders a 202 whose body could not be read as an
// acknowledgement.
func (c *Client) badAckError(subject string, attempt attemptResult) error {
	return fmt.Errorf("reporter: %s: 202 response carried an unreadable acknowledgement: %s",
		subject, c.redact(capText(attempt.cause, maxErrorMessageBytes)))
}

// statusText spells a status code for an error or a log line.
func (c *Client) statusText(status int) string {
	if text := http.StatusText(status); text != "" {
		return fmt.Sprintf("HTTP %d %s", status, text)
	}
	return fmt.Sprintf("HTTP %d", status)
}

// envelopeDetail renders the control plane's error code and message for an
// error, redacted and bounded, or "" when the response carried no envelope.
func (c *Client) envelopeDetail(attempt attemptResult) string {
	if !attempt.hasEnvelope {
		return ""
	}
	code := c.redact(capText(attempt.envelope.Error.Code, maxErrorCodeBytes))
	message := c.redact(capText(attempt.envelope.Error.Message, maxErrorMessageBytes))
	switch {
	case code != "" && message != "":
		return fmt.Sprintf(": code %q: %s", code, message)
	case code != "":
		return fmt.Sprintf(": code %q", code)
	case message != "":
		return ": " + message
	default:
		return ""
	}
}

// envelopeCode is the control plane's error code for a log line, redacted and
// bounded, or "" when the response carried no envelope.
func (c *Client) envelopeCode(attempt attemptResult) string {
	if !attempt.hasEnvelope {
		return ""
	}
	return c.redact(capText(attempt.envelope.Error.Code, maxErrorCodeBytes))
}

// attemptSummary is the bounded, redacted description of an attempt for a log
// line: the transport failure's text or the envelope's code, never the
// response body and never the agent token.
func (c *Client) attemptSummary(attempt attemptResult) string {
	if attempt.cause != "" {
		return attempt.cause
	}
	if code := c.envelopeCode(attempt); code != "" {
		return "code " + code
	}
	return ""
}

// clock returns the client's clock, falling back to the wall clock so a Client
// assembled without NewClient still reports a time instead of calling a nil
// function.
func (c *Client) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// log returns the client's logger, falling back to the default one for the
// same reason clock falls back to the wall clock.
func (c *Client) log() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

// redact removes the agent token from text that came from outside this
// package, so a control-plane message or a proxy's error page that echoed a
// header can never put the credential into the agent's log or into a returned
// error (AAP §0.14.1: agent logs are always safe to paste).
func (c *Client) redact(text string) string {
	if c.opts.Token == "" || !strings.Contains(text, c.opts.Token) {
		return text
	}
	return strings.ReplaceAll(text, c.opts.Token, "[redacted]")
}

// capText bounds text that came from outside the agent. The cut lands on a
// rune boundary so the result is still valid text, and the ellipsis marks it
// as truncated rather than silently shorter.
func capText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + "..."
}
