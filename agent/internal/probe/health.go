// Package probe runs the read-only service health probes that execute on a
// monitored host — a TCP connect, an HTTP GET or a process-presence lookup —
// each bounded by a per-check timeout and answering ok, degraded or down. It
// writes nothing to disk, keeps no history and is never audited per probe: a
// failed probe is data for the report, not an error for the caller. Service
// identity, the record upsert and the recorded health transitions stay with
// the backend's discovery service, which is authoritative over this one.
package probe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	gcommon "github.com/shirou/gopsutil/v4/common"
)

// Probe statuses. These are the exact values the backend accepts for
// services[].checks[].status in a report and for services_health_events.status.
const (
	// StatusOK means the probe reached its target and the target answered as a
	// healthy instance of the service would.
	StatusOK = "ok"
	// StatusDegraded means the target answered but refused the probe's own
	// request (an HTTP 4xx): the process is alive, the surface it answers on is
	// not healthy.
	StatusDegraded = "degraded"
	// StatusDown means the target did not answer, answered with a server error,
	// or could not be probed at all.
	StatusDown = "down"
)

// Probe kinds, matching the kind column of the backend's service_checks table
// and the kind field of a configured check.
const (
	// KindTCP opens a TCP connection to Target:Port.
	KindTCP = "tcp"
	// KindHTTP issues a plain HTTP GET against Target, optionally joined with
	// Path and Port.
	KindHTTP = "http"
	// KindProcess looks for a matching process in the host's process table.
	KindProcess = "process"
)

// Timeout bounds applied to every probe attempt.
const (
	// DefaultTimeout bounds a check that names no timeout. Two seconds is long
	// enough for a healthy service on a busy host, and short enough that a
	// report cycle carrying several checks still fits inside one report
	// interval.
	DefaultTimeout = 2 * time.Second
	// MaxTimeout clamps any configured or pushed timeout. A check may not stall
	// the collection loop or an on-demand probe request, so any larger value is
	// reduced to this ceiling.
	MaxTimeout = 5 * time.Second
	// MaxConcurrentProbes is the largest number of probe workers one Run starts.
	// One host's report cycle must not fan out an unbounded number of
	// simultaneous dials and requests: the pool bounds both the goroutines and
	// the connections they hold, so a longer check list waits in the queue
	// instead of starting a goroutine per check.
	MaxConcurrentProbes = 32
)

// Stable detail codes. Result.Detail carries one of these, and nothing else,
// so the backend can store the reason in services_health_events.detail and the
// dashboard can group by it.
const (
	detailInvalidCheck      = "invalid_check"
	detailUnsupportedKind   = "unsupported_kind"
	detailContextCancelled  = "context_cancelled"
	detailDeadlineExceeded  = "deadline_exceeded"
	detailTimeout           = "timeout"
	detailConnectionRefused = "connection_refused"
	detailDialFailed        = "dial_failed"
	detailInvalidTarget     = "invalid_target"
	detailTooManyRedirects  = "too_many_redirects"
	detailRequestFailed     = "request_failed"
	detailProcessNotFound   = "process_not_found"
	detailEnumerationFailed = "enumeration_failed"
)

// Fixed bounds that keep one probe predictable.
const (
	// guardMargin is added to the largest effective check timeout before Run
	// stops waiting: it absorbs goroutine scheduling and the bounded body
	// drain, so a check that answers inside its own timeout still lands.
	guardMargin = 250 * time.Millisecond
	// maxRedirects is how many redirects an HTTP check follows before
	// reporting too_many_redirects. Three covers the chains a real service
	// produces (http to https, host to canonical host, trailing-slash fix)
	// without letting a redirect loop spend a whole probe budget.
	maxRedirects = 3
	// maxBodyDrainBytes caps how much of a response body an HTTP check reads
	// before closing the connection. The prefix is discarded so the connection
	// can be reused; nothing from the body is retained, because a health probe
	// must not become a path for a service's response data to reach the report.
	maxBodyDrainBytes = 4 << 10
	// userAgent identifies this agent on every probe request.
	userAgent = "fleetview-agent/probe"
	// processScanWorkers is the width of the fixed pool one process check walks
	// the process table with. Each pid costs blocking procfs reads, so a small
	// pool overlaps them, but the width is a constant and never one goroutine
	// per process: a busy host runs thousands of processes and the agent's
	// goroutine count is bounded by design.
	processScanWorkers = 8
	// processReadBuffer is the per-worker buffer a pid's comm and command line
	// are read into. comm is one short line and the first command-line argument
	// almost always fits in a page; a longer one is re-read whole, so it is
	// never compared truncated.
	processReadBuffer = 4096
)

// Sentinels used only inside this package: a caller of Run sees a Result and
// never an error.
var (
	errEmptyTarget      = errors.New("probe target is empty")
	errTooManyRedirects = errors.New("redirect limit exceeded")
)

// Check is one configured probe request. Its fields mirror the agent's
// configuration entry for a service check field for field, so a caller
// converts one to the other by assignment; the interval a check repeats on
// stays with the caller.
type Check struct {
	// ID identifies the check in the host's configuration.
	ID string `json:"id"`
	// Name labels the result in the report, falling back to ID when empty.
	Name string `json:"name"`
	// Kind selects the probe: KindTCP, KindHTTP or KindProcess.
	Kind string `json:"kind"`
	// Target is the host to dial, the host or URL to request, or the process
	// (or systemd unit) name to look for.
	Target string `json:"target"`
	// Port is the TCP port of a tcp check, and the port an http check's bare
	// host target is completed with when it carries none.
	Port int `json:"port,omitempty"`
	// Path is the request path for an http check whose Target names a bare
	// host rather than a URL that already carries a path.
	Path string `json:"path,omitempty"`
	// Timeout bounds this check's attempt, winning over TimeoutMS. It is
	// internal and never serialised, because a time.Duration marshals as a
	// bare nanosecond count.
	Timeout time.Duration `json:"-"`
	// TimeoutMS is the wire form of Timeout, in milliseconds, with zero
	// meaning DefaultTimeout. It exists so a probe.run request decoded from the
	// control channel can carry a bound without depending on Go's Duration
	// encoding.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// Result is what one check produced. A Result with StatusOK leaves Detail
// empty so a healthy check serialises as exactly {"name","status","latency_ms"}
// in the report.
type Result struct {
	// Name is Check.Name, falling back to Check.ID, so a result is never
	// anonymous in the UI.
	Name string `json:"name"`
	// Status is StatusOK, StatusDegraded or StatusDown and is never empty.
	Status string `json:"status"`
	// LatencyMS is whole milliseconds from the start of the probe attempt to
	// its answer or its failure; sub-millisecond attempts report 0.
	LatencyMS int64 `json:"latency_ms"`
	// Detail is the stable code from the detail constants above and is empty
	// whenever Status is StatusOK.
	Detail string `json:"detail,omitempty"`
}

// Run executes every check and returns one result per check, in input order:
// results[i] belongs to checks[i] whatever the checks do. The checks run over a
// fixed pool of at most MaxConcurrentProbes workers, so the goroutines and the
// simultaneous connections a run reaches stay bounded however long the list is.
// The whole run is bounded by ceil(checks/MaxConcurrentProbes) times the largest
// effective check timeout plus a short guard margin, never by the sum of every
// check's own timeout, and every returned result carries a non-empty Status — a
// check the run did not finish is reported down rather than left as a zero
// value.
func Run(ctx context.Context, checks []Check) []Result {
	if ctx == nil {
		ctx = context.Background()
	}
	results := make([]Result, len(checks))
	if len(checks) == 0 {
		// Non-nil, so an empty check list marshals as [] in the report.
		return results
	}

	// Each worker publishes into its own slot, so a run cut short by
	// cancellation can report the remaining checks down without reading a
	// result a worker is still writing.
	slots := make([]atomic.Pointer[Result], len(checks))
	client := newHTTPClient()

	var wg sync.WaitGroup
	workers := len(checks)
	if workers > MaxConcurrentProbes {
		workers = MaxConcurrentProbes
	}
	// The queue is filled and closed up front, so no feeder goroutine exists to
	// leak and no worker can block on a send: a worker that leaves early simply
	// leaves its share of the indices unclaimed, and the assembly loop below
	// reports them down.
	jobs := make(chan int, len(checks))
	for i := range checks {
		jobs <- i
	}
	close(jobs)

	// A fixed pool, never one goroutine per check: the count must not grow with
	// the configured list. A target that never answers costs its own timeout,
	// and the checks queued behind it keep their place for the next round.
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					// The run is already cancelled or past its deadline: leave
					// this index unpublished so the assembly loop reports it down
					// with the abort detail.
					return
				}
				result := runCheck(ctx, checks[i], client)
				slots[i].Store(&result)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	started := time.Now()
	// A pool of workers runs ceil(len(checks)/workers) rounds and every round may
	// cost the largest effective timeout, so the guard allows each check its own
	// timeout: a list within one pool width keeps the previous single-timeout
	// bound, and a longer list is not reported down merely for having waited in
	// the queue.
	rounds := (len(checks) + workers - 1) / workers
	guard := time.NewTimer(time.Duration(rounds)*maxEffectiveTimeout(checks) + guardMargin)
	defer guard.Stop()

	// abortDetail stays empty when the work finished: done closes only after
	// the last worker published, so a slot still empty after this select
	// belongs to a run the context or the guard cut short. A worker that saw the
	// context end and left its indices unpublished can close done before this
	// select runs, so the context is also consulted on that branch: the skipped
	// checks are still reported down as cancelled rather than with no reason.
	abortDetail := ""
	select {
	case <-done:
		if ctx.Err() != nil {
			abortDetail = detailContextCancelled
		}
	case <-ctx.Done():
		abortDetail = detailContextCancelled
	case <-guard.C:
		abortDetail = detailDeadlineExceeded
	}

	for i := range checks {
		name := resultName(checks[i])
		if published := slots[i].Load(); published != nil {
			results[i] = *published
			results[i].Name = name
			continue
		}
		// The run returned before this check published: report it down with
		// the reason, so no zero-value Status ever reaches the report.
		results[i] = Result{
			Name:      name,
			Status:    StatusDown,
			Detail:    abortDetail,
			LatencyMS: elapsedMS(started),
		}
	}
	return results
}

// runCheck executes one check under its own derivation of ctx. The derived
// context is what bounds the attempt: it stops a check from outliving its
// timeout even where the probe itself forgot to.
func runCheck(ctx context.Context, check Check, client *http.Client) Result {
	ctx, cancel := context.WithTimeout(ctx, effectiveTimeout(check))
	defer cancel()

	var result Result
	switch check.Kind {
	case KindTCP:
		result = probeTCP(ctx, check)
	case KindHTTP:
		result = probeHTTP(ctx, client, check)
	case KindProcess:
		result = probeProcess(ctx, check)
	default:
		// An unknown kind is a configuration fault. It is never reported as
		// healthy, and it is never an error the caller has to translate.
		result = Result{Status: StatusDown, Detail: detailUnsupportedKind}
	}
	result.Name = resultName(check)
	return result
}

// probeTCP opens a TCP connection and closes it again. The handshake alone
// answers whether the service accepts connections, so the probe writes
// nothing, reads nothing and parses no banner.
func probeTCP(ctx context.Context, check Check) Result {
	target := strings.TrimSpace(check.Target)
	if target == "" || check.Port < 1 || check.Port > 65535 {
		return Result{Status: StatusDown, Detail: detailInvalidCheck}
	}

	dialer := net.Dialer{Timeout: effectiveTimeout(check)}
	start := time.Now()
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(target, strconv.Itoa(check.Port)))
	latency := elapsedMS(start)
	if err != nil {
		// The time to the failure is reported too: it is how long the probe
		// waited, which is what the dashboard shows.
		return Result{Status: StatusDown, Detail: classifyDial(err), LatencyMS: latency}
	}
	conn.Close()
	return Result{Status: StatusOK, LatencyMS: latency}
}

// classifyDial turns a failed connection attempt into a stable detail code.
func classifyDial(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return detailContextCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return detailTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return detailTimeout
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return detailConnectionRefused
	}
	return detailDialFailed
}

// probeHTTP issues one plain GET and grades the answer. It sends no
// credentials, no cookies and no header the check did not ask for, and discards
// the response body: nothing from the response — body, header or URL — is
// retained, logged or placed in the report, because a health probe must not
// become a way to read a service's data.
func probeHTTP(ctx context.Context, client *http.Client, check Check) Result {
	endpoint, err := buildProbeURL(check)
	if err != nil {
		detail := detailInvalidTarget
		if errors.Is(err, errEmptyTarget) {
			detail = detailInvalidCheck
		}
		return Result{Status: StatusDown, Detail: detail}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return Result{Status: StatusDown, Detail: detailInvalidTarget}
	}
	req.Header.Set("User-Agent", userAgent)

	// Latency ends when the response headers arrive: draining the body is not
	// part of the service's answer time.
	start := time.Now()
	resp, err := client.Do(req)
	latency := elapsedMS(start)
	if err != nil {
		return Result{Status: StatusDown, Detail: classifyRequest(err), LatencyMS: latency}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBodyDrainBytes))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 400:
		return Result{Status: StatusOK, LatencyMS: latency}
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		// The service answers but rejects the probe's request: the process is
		// alive and its surface is not, which is the amber state the dashboard
		// shows.
		return Result{Status: StatusDegraded, Detail: httpDetail(resp.StatusCode), LatencyMS: latency}
	default:
		// A 5xx is down, not degraded: the service is answering but cannot
		// serve, which is an outage the operator must act on. Codes below 200
		// cannot be a final response and are treated the same way.
		return Result{Status: StatusDown, Detail: httpDetail(resp.StatusCode), LatencyMS: latency}
	}
}

// httpDetail is the detail code an unexpected HTTP status maps to, e.g.
// http_404 for a not-found and http_503 for an unavailable service.
func httpDetail(code int) string {
	return "http_" + strconv.Itoa(code)
}

// classifyRequest turns a failed HTTP attempt into a stable detail code. A
// refused redirect chain is called out on its own rather than falling through
// to the catch-all, so an operator can tell a loop from an unreachable host.
func classifyRequest(err error) string {
	switch {
	case errors.Is(err, errTooManyRedirects):
		return detailTooManyRedirects
	case errors.Is(err, context.Canceled):
		return detailContextCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return detailTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return detailTimeout
	}
	return detailRequestFailed
}

// buildProbeURL resolves the request URL of an http check. A Target that
// carries a scheme is used as given, provided the scheme is http or https;
// anything else is treated as a bare host and composed into an http URL, with
// the check's Port filling a missing port and its Path filling a missing path.
// The absolute form is recognised by "://" rather than by url.Parse's scheme
// field, because url.Parse reads the "localhost" of a bare "localhost:8080"
// target as the scheme.
func buildProbeURL(check Check) (*url.URL, error) {
	target := strings.TrimSpace(check.Target)
	if target == "" {
		return nil, fmt.Errorf("probe target: %w", errEmptyTarget)
	}

	if strings.Contains(target, "://") {
		u, err := url.Parse(target)
		if err != nil {
			return nil, fmt.Errorf("parse probe target: %w", err)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("probe target scheme %q is not http or https", u.Scheme)
		}
		if u.Host == "" {
			return nil, errors.New("probe target has no host")
		}
		if u.Path == "" {
			u.Path = normalizePath(check.Path)
		}
		return u, nil
	}

	u, err := url.Parse("http://" + target)
	if err != nil {
		return nil, fmt.Errorf("parse probe target: %w", err)
	}
	if u.Hostname() == "" {
		return nil, errors.New("probe target has no host")
	}
	if check.Port > 0 && u.Port() == "" {
		u.Host = net.JoinHostPort(u.Hostname(), strconv.Itoa(check.Port))
	}
	if u.Path == "" {
		u.Path = normalizePath(check.Path)
	}
	return u, nil
}

// normalizePath gives a configured request path its leading slash, leaving an
// empty path empty.
func normalizePath(p string) string {
	if p == "" || strings.HasPrefix(p, "/") {
		return p
	}
	return "/" + p
}

// newHTTPClient builds the client every HTTP check of one run shares. The
// client-wide timeout is a last resort: each attempt is already bounded by its
// own context deadline, and the redirect bound keeps a redirect loop from
// spending the probe's budget one hop at a time.
func newHTTPClient() *http.Client {
	return &http.Client{
		Timeout: MaxTimeout,
		CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) > maxRedirects {
				return errTooManyRedirects
			}
			return nil
		},
	}
}

// probeProcess decides whether a process matching the check's target is
// running, from the host's process table. It never runs systemctl, pgrep or
// any other command: on a systemd host the unit name still resolves through
// the processes that unit started.
//
// The table is walked straight from procfs — one comm read, one exe link and
// one cmdline read per pid, spread over a small fixed pool — rather than
// through gopsutil's per-process accessors, which stat each pid directory and
// fall back to the status file: on a host running thousands of processes that
// walk outruns DefaultTimeout and reports a running process as down/timeout.
func probeProcess(ctx context.Context, check Check) Result {
	target := strings.TrimSpace(check.Target)
	if target == "" {
		return Result{Status: StatusDown, Detail: detailInvalidCheck}
	}
	// A unit target such as nginx.service names the unit; what is watched for
	// is the process of that name.
	target = strings.TrimSuffix(target, ".service")
	if target == "" {
		return Result{Status: StatusDown, Detail: detailInvalidCheck}
	}

	start := time.Now()
	root := procRoot(ctx)
	pids, err := listProcessIDs(root)
	if err != nil {
		detail := detailEnumerationFailed
		if ctx.Err() != nil {
			detail = contextDetail(ctx)
		}
		return Result{Status: StatusDown, Detail: detail, LatencyMS: elapsedMS(start)}
	}

	found, err := scanProcessTable(ctx, root, pids, target)
	if err != nil {
		return Result{Status: StatusDown, Detail: contextDetail(ctx), LatencyMS: elapsedMS(start)}
	}
	if found {
		return Result{Status: StatusOK, LatencyMS: elapsedMS(start)}
	}
	return Result{Status: StatusDown, Detail: detailProcessNotFound, LatencyMS: elapsedMS(start)}
}

// procRoot resolves the directory the process table is read from. The lookup
// follows gopsutil's own precedence — a context value under common.EnvKey
// first, then the HOST_PROC environment variable, then /proc — so a host, a
// container or a test that redirects gopsutil to another process table reaches
// this scan at the same path.
func procRoot(ctx context.Context) string {
	if env, ok := ctx.Value(gcommon.EnvKey).(gcommon.EnvMap); ok {
		if root := env[gcommon.HostProcEnvKey]; root != "" {
			return root
		}
	}
	if root := os.Getenv(string(gcommon.HostProcEnvKey)); root != "" {
		return root
	}
	return "/proc"
}

// listProcessIDs enumerates the process table at root and returns its pid
// entries. Only all-digit names are pids: the table also carries files such as
// uptime and loadavg and links such as self, and an entry that is not a pid is
// not a process to inspect.
func listProcessIDs(root string) ([]string, error) {
	dir, err := os.Open(root)
	if err != nil {
		return nil, fmt.Errorf("open process table %q: %w", root, err)
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, fmt.Errorf("list process table %q: %w", root, err)
	}
	pids := make([]string, 0, len(names))
	for _, name := range names {
		if isPIDName(name) {
			pids = append(pids, name)
		}
	}
	return pids, nil
}

// isPIDName reports whether name is a strictly numeric pid entry, the shape
// gopsutil accepts when it lists the process table: a name carrying anything
// but digits is not a pid.
func isPIDName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

// scanProcessTable walks the listed pids looking for one whose names match
// target, and reports whether one was found. An error means the walk stopped
// before every pid was inspected because the context ended: an incomplete walk
// knows nothing about the pids it did not read, so the caller must not report
// process_not_found from it.
func scanProcessTable(ctx context.Context, root string, pids []string, target string) (bool, error) {
	// The queue is filled and closed up front, so no feeder goroutine exists
	// to leak and no worker can block on a send. A worker that stops early
	// simply leaves its share of the pids unread.
	jobs := make(chan string, len(pids))
	for _, pid := range pids {
		jobs <- pid
	}
	close(jobs)

	workers := processScanWorkers
	if workers > len(pids) {
		workers = len(pids)
	}

	var found, stopped atomic.Bool
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			// One buffer per worker, reused for every pid it reads, so the
			// walk allocates a fixed amount however long the table is.
			buf := make([]byte, processReadBuffer)
			for pid := range jobs {
				if found.Load() {
					return
				}
				if ctx.Err() != nil {
					// The pid in hand was not inspected, so the walk is
					// incomplete: record that it stopped and let the caller
					// report the context's reason rather than a missing
					// process.
					stopped.Store(true)
					return
				}
				comm, exe, argv0 := readProcessNames(filepath.Join(root, pid), buf)
				if matchProcessNames(comm, exe, argv0, target) {
					found.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()

	if found.Load() {
		return true, nil
	}
	if stopped.Load() {
		return false, ctx.Err()
	}
	return false, nil
}

// readProcessNames reads the three places a process name can appear from one
// /proc/<pid> directory: the kernel comm name, the executable's path and the
// command line's first argument. buf is the caller's scratch space for the two
// file reads. A name that cannot be read comes back empty and is skipped
// rather than failing the check, because a process owned by another user has
// an unreadable executable and command line and one that exited between the
// listing and the read has none at all, and the probe must still see the
// processes it may read.
func readProcessNames(dir string, buf []byte) (comm, exe, argv0 string) {
	if n, err := readProcFile(filepath.Join(dir, "comm"), buf); err == nil && n > 0 {
		// comm is one line: the kernel terminates it with a newline.
		comm = strings.TrimSuffix(string(buf[:n]), "\n")
	}
	exe, _ = os.Readlink(filepath.Join(dir, "exe"))
	argv0 = readArgv0(filepath.Join(dir, "cmdline"), buf)
	return comm, exe, argv0
}

// readArgv0 returns the first argument of a process's command line, which is
// the program as it was invoked. The kernel writes the arguments NUL
// terminated, so the first one ends at the first NUL. A command line whose
// read fills the whole buffer with no NUL in sight is re-read whole, so a very
// long argv[0] is compared at its full length rather than truncated.
func readArgv0(cmdlinePath string, buf []byte) string {
	n, err := readProcFile(cmdlinePath, buf)
	if err != nil || n <= 0 {
		return ""
	}
	argv := buf[:n]
	if i := bytes.IndexByte(argv, 0); i >= 0 {
		return string(argv[:i])
	}
	if n < len(buf) {
		// The whole command line fitted in the buffer and carried no NUL: it
		// is a single argument.
		return string(argv)
	}
	full, err := os.ReadFile(cmdlinePath)
	if err != nil || len(full) == 0 {
		return ""
	}
	if i := bytes.IndexByte(full, 0); i >= 0 {
		full = full[:i]
	}
	return string(full)
}

// readProcFile reads a small procfs file into buf with one open, one read and
// one close, retrying a read interrupted by a signal. It returns the number of
// bytes read; a file longer than buf reports buf's length, which the caller
// decides how to handle.
func readProcFile(path string, buf []byte) (int, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return 0, err
	}
	defer syscall.Close(fd)
	for {
		n, err := syscall.Read(fd, buf)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		return n, nil
	}
}

// matchProcessNames compares one process's three names against the target, case
// sensitively: the kernel comm name, the executable's path and the command
// line's first argument. The target is a process name, not a path, so the
// executable and argv[0] match on their final path component.
func matchProcessNames(comm, exe, argv0, target string) bool {
	// comm is the kernel's field for the process, which Linux truncates to 15
	// characters: a longer target is matched through the executable path and
	// argv[0] below.
	if comm == target {
		return true
	}
	if exe != "" && path.Base(exe) == target {
		return true
	}
	if argv0 != "" && path.Base(argv0) == target {
		return true
	}
	return false
}

// effectiveTimeout resolves the bound a check runs under: its own Timeout, else
// the wire TimeoutMS, else DefaultTimeout, clamped to MaxTimeout. A caller in
// this process sets Timeout deliberately, so it wins over the wire field.
func effectiveTimeout(check Check) time.Duration {
	timeout := check.Timeout
	if timeout <= 0 && check.TimeoutMS > 0 {
		timeout = time.Duration(check.TimeoutMS) * time.Millisecond
	}
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if timeout > MaxTimeout {
		timeout = MaxTimeout
	}
	return timeout
}

// maxEffectiveTimeout is the longest a well-behaved run can take: the checks
// run concurrently, so the bound is the largest timeout among them, never
// their sum.
func maxEffectiveTimeout(checks []Check) time.Duration {
	longest := time.Duration(0)
	for i := range checks {
		if timeout := effectiveTimeout(checks[i]); timeout > longest {
			longest = timeout
		}
	}
	if longest <= 0 {
		return DefaultTimeout
	}
	return longest
}

// contextDetail names why a context ended, in the detail vocabulary the report
// uses: a cancelled caller is context_cancelled, an expired deadline is a
// timeout.
func contextDetail(ctx context.Context) string {
	switch ctx.Err() {
	case context.Canceled:
		return detailContextCancelled
	case context.DeadlineExceeded:
		return detailTimeout
	default:
		return detailDeadlineExceeded
	}
}

// resultName is the name a result carries: the check's name, or its id when
// the name is empty.
func resultName(check Check) string {
	if check.Name != "" {
		return check.Name
	}
	return check.ID
}

// elapsedMS is the whole-millisecond duration since start, never negative and
// never fractional: a sub-millisecond attempt reports 0.
func elapsedMS(start time.Time) int64 {
	elapsed := time.Since(start)
	if elapsed <= 0 {
		return 0
	}
	return elapsed.Milliseconds()
}
