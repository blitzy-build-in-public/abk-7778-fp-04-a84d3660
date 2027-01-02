package probe

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gcommon "github.com/shirou/gopsutil/v4/common"
	"github.com/shirou/gopsutil/v4/process"
)

// loadServer answers every request with 200 after a short delay while recording
// the peak number of requests it handled at once, so a test can see how many
// probes the pool actually ran in parallel.
func loadServer(t *testing.T, delay time.Duration) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var active, peak atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cur := active.Add(1)
		for {
			old := peak.Load()
			if cur <= old || peak.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(delay)
		active.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, &peak
}

// httpChecks builds n distinct http checks against url.
func httpChecks(n int, url string) []Check {
	checks := make([]Check, n)
	for i := range checks {
		name := "check-" + strconv.Itoa(i)
		checks[i] = Check{ID: name, Name: name, Kind: KindHTTP, Target: url}
	}
	return checks
}

// TestRunBoundsConcurrentProbes runs more checks than the pool is wide and
// asserts that every check answered, in input order, while the number of
// simultaneous probes stayed inside the pool and above one (the pool really does
// run checks in parallel).
func TestRunBoundsConcurrentProbes(t *testing.T) {
	srv, peak := loadServer(t, 20*time.Millisecond)
	checks := httpChecks(MaxConcurrentProbes*2, srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	results := Run(ctx, checks)

	if len(results) != len(checks) {
		t.Fatalf("got %d results for %d checks", len(results), len(checks))
	}
	for i := range checks {
		if results[i].Name != checks[i].Name {
			t.Fatalf("results[%d].Name = %q, want %q", i, results[i].Name, checks[i].Name)
		}
		if results[i].Status != StatusOK {
			t.Fatalf("results[%d] = %+v, want %s", i, results[i], StatusOK)
		}
	}
	observed := peak.Load()
	t.Logf("pool width = %d, observed peak concurrency = %d", MaxConcurrentProbes, observed)
	if observed > MaxConcurrentProbes {
		t.Fatalf("observed %d concurrent probes, want at most %d", observed, MaxConcurrentProbes)
	}
	if observed < 2 {
		t.Fatalf("observed %d concurrent probes, want the pool to run checks in parallel", observed)
	}
}

// TestRunCoversMultipleRounds runs a list longer than one pool width plus a
// remainder, which proves the guard timer covers every round instead of
// reporting the queued checks down.
func TestRunCoversMultipleRounds(t *testing.T) {
	srv, peak := loadServer(t, 20*time.Millisecond)
	checks := httpChecks(MaxConcurrentProbes*2+1, srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	started := time.Now()
	results := Run(ctx, checks)

	for i := range checks {
		if results[i].Status != StatusOK {
			t.Fatalf("results[%d] = %+v, want %s", i, results[i], StatusOK)
		}
	}
	t.Logf("%d checks over %d workers took %s; observed peak concurrency = %d",
		len(checks), MaxConcurrentProbes, time.Since(started), peak.Load())
	if observed := peak.Load(); observed > MaxConcurrentProbes {
		t.Fatalf("observed %d concurrent probes, want at most %d", observed, MaxConcurrentProbes)
	}
}

// TestRunCancelledContextReportsEveryCheckDown covers a run whose context had
// already ended: every check is reported down with a reason, never with an empty
// status, whichever kind of check the list holds.
func TestRunCancelledContextReportsEveryCheckDown(t *testing.T) {
	t.Parallel()

	srv, _ := loadServer(t, time.Millisecond)
	processChecks := make([]Check, 5)
	for i := range processChecks {
		name := "proc-" + strconv.Itoa(i)
		processChecks[i] = Check{ID: name, Name: name, Kind: KindProcess, Target: "fleetview-probe-absent-process"}
	}
	lists := []struct {
		name   string
		checks []Check
	}{
		{"http checks", httpChecks(3, srv.URL)},
		{"process checks", processChecks},
	}
	for _, list := range lists {
		t.Run(list.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			started := time.Now()
			results := Run(ctx, list.checks)
			elapsed := time.Since(started)

			if len(results) != len(list.checks) {
				t.Fatalf("got %d results for %d checks", len(results), len(list.checks))
			}
			for i := range results {
				if results[i].Status != StatusDown {
					t.Errorf("results[%d] = %+v, want %s", i, results[i], StatusDown)
				}
				// A context that had already ended is a cancellation, never the
				// guard timer's deadline_exceeded: accepting either code would
				// let a run that labelled a cancelled probe as a hung one pass.
				if results[i].Detail != detailContextCancelled {
					t.Errorf("results[%d] = %+v, want detail %s", i, results[i], detailContextCancelled)
				}
				if results[i].Name != list.checks[i].Name {
					t.Errorf("results[%d].Name = %q, want %q", i, results[i].Name, list.checks[i].Name)
				}
			}
			if elapsed > time.Second {
				t.Errorf("cancelled run of %d checks took %s, want it inside 1s", len(list.checks), elapsed)
			}
			t.Logf("%s: cancelled run reported %s/%s after %s", list.name, results[0].Status, results[0].Detail, elapsed)
		})
	}
}

// TestRunEmptyCheckList covers the empty list: a non-nil empty slice, so the
// report marshals it as [] rather than null.
func TestRunEmptyCheckList(t *testing.T) {
	for _, checks := range [][]Check{nil, {}} {
		results := Run(context.Background(), checks)
		if results == nil {
			t.Fatalf("Run(%v) returned a nil slice", checks)
		}
		if len(results) != 0 {
			t.Fatalf("Run(%v) returned %d results, want 0", checks, len(results))
		}
		encoded, err := json.Marshal(results)
		if err != nil {
			t.Fatalf("marshal empty results: %v", err)
		}
		if string(encoded) != "[]" {
			t.Errorf("Run(%v) marshals as %s, want [] so the report carries an empty array", checks, encoded)
		}
	}
	results := Run(nil, nil)
	if results == nil || len(results) != 0 {
		t.Fatalf("Run(nil ctx) = %v, want a non-nil empty slice", results)
	}
}

// listenerOn opens a loopback TCP listener, keeps it accepting and closing
// connections until the test ends, and returns its port. The handshake is the
// whole answer a tcp check needs, so the listener reads nothing.
func listenerOn(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// closedPort returns a loopback port nothing listens on: the listener the
// kernel handed out is closed again, so a probe to it is refused.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a loopback port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("close the reserved listener: %v", err)
	}
	return port
}

// fixedTimeoutError is a net.Error that reports a timeout, standing in for the
// dialer's own "i/o timeout" without waiting for one to elapse.
type fixedTimeoutError struct{}

func (fixedTimeoutError) Error() string   { return "i/o timeout" }
func (fixedTimeoutError) Timeout() bool   { return true }
func (fixedTimeoutError) Temporary() bool { return true }

// TestEffectiveTimeoutAndMaxEffectiveTimeout pins how a check's bound is
// resolved: its own Timeout, else the wire TimeoutMS, else DefaultTimeout,
// clamped to MaxTimeout — and that a run's bound is the largest timeout among
// its checks, never their sum.
func TestEffectiveTimeoutAndMaxEffectiveTimeout(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		check Check
		want  time.Duration
	}{
		{"nothing set", Check{}, DefaultTimeout},
		{"timeout_ms set", Check{TimeoutMS: 1500}, 1500 * time.Millisecond},
		{"timeout wins over timeout_ms", Check{Timeout: time.Second, TimeoutMS: 4000}, time.Second},
		{"timeout_ms clamped to the ceiling", Check{TimeoutMS: 60000}, MaxTimeout},
		{"timeout clamped to the ceiling", Check{Timeout: time.Minute}, MaxTimeout},
		{"negative timeout with no timeout_ms", Check{Timeout: -time.Second}, DefaultTimeout},
		{"negative timeout_ms", Check{TimeoutMS: -10}, DefaultTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := effectiveTimeout(tc.check); got != tc.want {
				t.Errorf("effectiveTimeout(%+v) = %s, want %s", tc.check, got, tc.want)
			}
		})
	}

	if got := maxEffectiveTimeout(nil); got != DefaultTimeout {
		t.Errorf("maxEffectiveTimeout(nil) = %s, want %s", got, DefaultTimeout)
	}
	if got := maxEffectiveTimeout([]Check{{Timeout: time.Second}, {TimeoutMS: 3000}, {Timeout: time.Minute}}); got != MaxTimeout {
		t.Errorf("maxEffectiveTimeout = %s, want the clamped ceiling %s", got, MaxTimeout)
	}
	if got := maxEffectiveTimeout([]Check{{Timeout: time.Second}, {Timeout: 2 * time.Second}}); got != 2*time.Second {
		t.Errorf("maxEffectiveTimeout = %s, want the largest check timeout 2s", got)
	}
}

// TestBuildProbeURL covers how an http check's request URL is composed: an
// absolute http or https target is used as given, anything else is treated as a
// bare host and completed from Port and Path, and every shape that cannot name a
// host is refused rather than guessed at.
func TestBuildProbeURL(t *testing.T) {
	t.Parallel()

	accepted := []struct {
		name  string
		check Check
		want  string
	}{
		{"bare host", Check{Target: "127.0.0.1"}, "http://127.0.0.1"},
		{"host and port target", Check{Target: "localhost:8080/path"}, "http://localhost:8080/path"},
		{"port filled from the check", Check{Target: "127.0.0.1", Port: 8080}, "http://127.0.0.1:8080"},
		{"port kept from the target", Check{Target: "127.0.0.1:9090", Port: 8080}, "http://127.0.0.1:9090"},
		{"path filled without a leading slash", Check{Target: "127.0.0.1", Port: 8080, Path: "healthz"}, "http://127.0.0.1:8080/healthz"},
		{"path filled with a leading slash", Check{Target: "127.0.0.1", Port: 8080, Path: "/healthz"}, "http://127.0.0.1:8080/healthz"},
		{"surrounding space ignored", Check{Target: " 127.0.0.1 ", Port: 8080}, "http://127.0.0.1:8080"},
		{"absolute http target", Check{Target: "http://127.0.0.1:8080", Path: "status"}, "http://127.0.0.1:8080/status"},
		{"absolute target keeps its own path", Check{Target: "https://127.0.0.1/health", Path: "ignored"}, "https://127.0.0.1/health"},
		{"absolute target ignores the check port", Check{Target: "https://127.0.0.1", Port: 8443}, "https://127.0.0.1"},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := buildProbeURL(tc.check)
			if err != nil {
				t.Fatalf("buildProbeURL(%+v) = %v, want %s", tc.check, err, tc.want)
			}
			if got.String() != tc.want {
				t.Errorf("buildProbeURL(%+v) = %q, want %q", tc.check, got.String(), tc.want)
			}
		})
	}

	refused := []struct {
		name     string
		target   string
		wantErr  error
		wantText string
	}{
		{"empty", "", errEmptyTarget, "probe target is empty"},
		{"whitespace only", "   ", errEmptyTarget, "probe target is empty"},
		{"unsupported scheme", "ftp://127.0.0.1/health", nil, "is not http or https"},
		{"absolute target with no host", "http:///path", nil, "has no host"},
		{"unparseable absolute target", "http://[::1", nil, "parse probe target"},
		{"bare target with no hostname", ":8080", nil, "has no host"},
		{"unparseable bare target", "%zz", nil, "parse probe target"},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := buildProbeURL(Check{Target: tc.target})
			if err == nil {
				t.Fatalf("buildProbeURL(%q) = %s, want a refusal", tc.target, got)
			}
			if got != nil {
				t.Errorf("buildProbeURL(%q) returned %v beside the error, want nil", tc.target, got)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("error %v does not wrap %v", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("error %q does not name %q", err, tc.wantText)
			}
		})
	}
}

// TestNormalizePath proves a configured request path gets its leading slash and
// that an empty path stays empty, so a bare host target is requested at "/"
// rather than at a path the operator never wrote.
func TestNormalizePath(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"":        "",
		"/":       "/",
		"/health": "/health",
		"health":  "/health",
		"a/b":     "/a/b",
	}
	for in, want := range cases {
		if got := normalizePath(in); got != want {
			t.Errorf("normalizePath(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestProbeTCPGradesLoopback covers the tcp check end to end against loopback:
// an accepted handshake is ok, a refused connection is down with the refused
// detail, and a check that names no usable target is down as invalid rather
// than dialling anything.
func TestProbeTCPGradesLoopback(t *testing.T) {
	t.Parallel()

	open := listenerOn(t)
	closed := closedPort(t)

	accepted := runCheck(context.Background(), Check{
		ID: "open", Name: "open port", Kind: KindTCP, Target: "127.0.0.1", Port: open,
	}, newHTTPClient())
	if accepted.Status != StatusOK {
		t.Fatalf("probe of an accepting port = %+v, want %s", accepted, StatusOK)
	}
	if accepted.Detail != "" {
		t.Errorf("accepted probe Detail = %q, want empty so a healthy check serialises without one", accepted.Detail)
	}
	if accepted.Name != "open port" {
		t.Errorf("accepted probe Name = %q, want the check's name", accepted.Name)
	}
	if accepted.LatencyMS < 0 {
		t.Errorf("accepted probe LatencyMS = %d, want a non-negative latency", accepted.LatencyMS)
	}

	refused := runCheck(context.Background(), Check{
		ID: "closed", Kind: KindTCP, Target: "127.0.0.1", Port: closed,
	}, newHTTPClient())
	if refused.Status != StatusDown || refused.Detail != detailConnectionRefused {
		t.Errorf("probe of a closed port = %+v, want %s/%s", refused, StatusDown, detailConnectionRefused)
	}
	if refused.Name != "closed" {
		t.Errorf("refused probe Name = %q, want the check's id when it has no name", refused.Name)
	}

	invalid := []Check{
		{ID: "no target", Kind: KindTCP, Port: open},
		{ID: "blank target", Kind: KindTCP, Target: "   ", Port: open},
		{ID: "no port", Kind: KindTCP, Target: "127.0.0.1"},
		{ID: "port too high", Kind: KindTCP, Target: "127.0.0.1", Port: 65536},
		{ID: "negative port", Kind: KindTCP, Target: "127.0.0.1", Port: -1},
	}
	for _, check := range invalid {
		started := time.Now()
		result := runCheck(context.Background(), check, newHTTPClient())
		elapsed := time.Since(started)
		if result.Status != StatusDown || result.Detail != detailInvalidCheck {
			t.Errorf("runCheck(%+v) = %+v, want %s/%s", check, result, StatusDown, detailInvalidCheck)
		}
		// An unusable target is refused before any dial: it must come back in a
		// small fraction of the timeout a real attempt would spend.
		if elapsed > 250*time.Millisecond {
			t.Errorf("runCheck(%+v) took %s, want it refused without dialling", check, elapsed)
		}
	}
}

// TestProbeTCPReportsACancelledContext proves a dial under an already-cancelled
// context is reported as cancelled rather than as a generic dial failure.
func TestProbeTCPReportsACancelledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := runCheck(ctx, Check{ID: "open", Kind: KindTCP, Target: "127.0.0.1", Port: listenerOn(t)}, newHTTPClient())
	if result.Status != StatusDown || result.Detail != detailContextCancelled {
		t.Errorf("cancelled tcp probe = %+v, want %s/%s", result, StatusDown, detailContextCancelled)
	}
}

// TestProbeTCPReportsATimeout proves a dial that is already out of time is
// reported as a timeout: the check runs under a deadline that has passed, so
// the attempt is abandoned at once instead of waiting for a handshake.
func TestProbeTCPReportsATimeout(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	started := time.Now()
	result := runCheck(ctx, Check{
		ID: "timed-out", Kind: KindTCP, Target: "127.0.0.1", Port: listenerOn(t), Timeout: time.Second,
	}, newHTTPClient())
	elapsed := time.Since(started)

	if result.Status != StatusDown || result.Detail != detailTimeout {
		t.Errorf("tcp probe past its deadline = %+v, want %s/%s", result, StatusDown, detailTimeout)
	}
	if elapsed > time.Second {
		t.Errorf("tcp probe past its deadline took %s, want it reported promptly", elapsed)
	}
	t.Logf("tcp probe past its deadline = %s/%s after %s", result.Status, result.Detail, elapsed)
}

// TestClassifyDialTurnsFailuresIntoStableCodes covers the detail vocabulary a
// failed dial maps to, without waiting for a real timeout: a cancelled context,
// an expired deadline, a dialler timeout, a refused connection and the
// catch-all.
func TestClassifyDialTurnsFailuresIntoStableCodes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"cancelled", fmt.Errorf("dial tcp: %w", context.Canceled), detailContextCancelled},
		{"deadline exceeded", fmt.Errorf("dial tcp: %w", context.DeadlineExceeded), detailTimeout},
		{"dialler timeout", &net.OpError{Op: "dial", Net: "tcp", Err: fixedTimeoutError{}}, detailTimeout},
		{"connection refused", fmt.Errorf("dial tcp: %w", syscall.ECONNREFUSED), detailConnectionRefused},
		{"anything else", errors.New("network is unreachable"), detailDialFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := classifyDial(tc.err); got != tc.want {
				t.Errorf("classifyDial(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

// TestProbeHTTPGradesStatusCodes covers the HTTP check's grading: a 2xx or a
// followed redirect is ok, a 4xx is degraded (the process answers, its surface
// does not), a 5xx is down, and the detail names the status. It also proves the
// probe sends the agent's own user agent and follows no more than maxRedirects
// hops.
func TestProbeHTTPGradesStatusCodes(t *testing.T) {
	t.Parallel()

	var (
		mu sync.Mutex
		ua string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ua = r.Header.Get("User-Agent")
		mu.Unlock()

		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("body", 4096)))
		case "/nocontent":
			w.WriteHeader(http.StatusNoContent)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		case "/notfound":
			w.WriteHeader(http.StatusNotFound)
		case "/unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)

	client := newHTTPClient()
	cases := []struct {
		name       string
		path       string
		wantStatus string
		wantDetail string
	}{
		{"200", "/ok", StatusOK, ""},
		{"204", "/nocontent", StatusOK, ""},
		{"302 followed", "/redirect", StatusOK, ""},
		{"404", "/notfound", StatusDegraded, "http_404"},
		{"503", "/unavailable", StatusDown, "http_503"},
		{"500", "/default", StatusDown, "http_500"},
		{"redirect loop", "/loop", StatusDown, detailTooManyRedirects},
	}
	for _, tc := range cases {
		// The subtests share one server and one captured user agent, so they
		// run in sequence rather than in parallel.
		t.Run(tc.name, func(t *testing.T) {
			result := runCheck(context.Background(), Check{
				ID: "web", Name: "web", Kind: KindHTTP, Target: srv.URL + tc.path,
			}, client)
			if result.Status != tc.wantStatus || result.Detail != tc.wantDetail {
				t.Errorf("probe of %s = %+v, want %s/%q", tc.name, result, tc.wantStatus, tc.wantDetail)
			}
			if result.LatencyMS < 0 {
				t.Errorf("probe of %s LatencyMS = %d, want a non-negative latency", tc.name, result.LatencyMS)
			}
		})
	}

	mu.Lock()
	gotUA := ua
	mu.Unlock()
	if gotUA != userAgent {
		t.Errorf("probe User-Agent = %q, want %q", gotUA, userAgent)
	}
}

// TestProbeHTTPReportsRequestFailures covers the failures before a status code
// exists: an invalid target, an empty target, a refused connection, a cancelled
// context and a service that never answers inside the check's own timeout.
func TestProbeHTTPReportsRequestFailures(t *testing.T) {
	t.Parallel()

	t.Run("empty target", func(t *testing.T) {
		t.Parallel()

		result := runCheck(context.Background(), Check{ID: "web", Kind: KindHTTP}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailInvalidCheck {
			t.Errorf("probe with no target = %+v, want %s/%s", result, StatusDown, detailInvalidCheck)
		}
	})

	t.Run("unsupported scheme", func(t *testing.T) {
		t.Parallel()

		result := runCheck(context.Background(), Check{ID: "web", Kind: KindHTTP, Target: "ftp://127.0.0.1/health"}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailInvalidTarget {
			t.Errorf("probe of an ftp target = %+v, want %s/%s", result, StatusDown, detailInvalidTarget)
		}
	})

	t.Run("unparseable target", func(t *testing.T) {
		t.Parallel()

		result := runCheck(context.Background(), Check{ID: "web", Kind: KindHTTP, Target: "://bad"}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailInvalidTarget {
			t.Errorf("probe of an unparseable target = %+v, want %s/%s", result, StatusDown, detailInvalidTarget)
		}
	})

	t.Run("refused connection", func(t *testing.T) {
		t.Parallel()

		target := "http://127.0.0.1:" + strconv.Itoa(closedPort(t)) + "/health"
		result := runCheck(context.Background(), Check{ID: "web", Kind: KindHTTP, Target: target}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailRequestFailed {
			t.Errorf("probe of a closed port = %+v, want %s/%s", result, StatusDown, detailRequestFailed)
		}
	})

	t.Run("cancelled context", func(t *testing.T) {
		t.Parallel()

		srv, _ := loadServer(t, time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		result := runCheck(ctx, Check{ID: "web", Kind: KindHTTP, Target: srv.URL}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailContextCancelled {
			t.Errorf("probe under a cancelled context = %+v, want %s/%s", result, StatusDown, detailContextCancelled)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			// Answer only once the probe has given up, so the check costs one
			// timeout and no more.
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)

		started := time.Now()
		result := runCheck(context.Background(), Check{
			ID: "web", Kind: KindHTTP, Target: srv.URL, Timeout: 40 * time.Millisecond,
		}, newHTTPClient())
		elapsed := time.Since(started)
		if result.Status != StatusDown || result.Detail != detailTimeout {
			t.Errorf("probe of a silent service = %+v, want %s/%s", result, StatusDown, detailTimeout)
		}
		if elapsed > 300*time.Millisecond {
			t.Errorf("probe of a silent service took %s, want it inside its 40ms timeout plus a short guard", elapsed)
		}
		t.Logf("probe of a silent service = %s/%s after %s", result.Status, result.Detail, elapsed)
	})
}

// TestProbeHTTPComposesTheRequestFromHostPortAndPath proves both shapes an http
// check can take reach the path they name: a full URL carries its own path, and
// a bare host is completed from the check's Port and Path, with the leading
// slash supplied when the configured path omits it.
func TestProbeHTTPComposesTheRequestFromHostPortAndPath(t *testing.T) {
	t.Parallel()

	var (
		mu    sync.Mutex
		paths []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path != "/healthz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	host, portText, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatalf("split %q into host and port: %v", srv.URL, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse port %q: %v", portText, err)
	}

	cases := []struct {
		name  string
		check Check
	}{
		{"full url with a path", Check{ID: "url", Kind: KindHTTP, Target: srv.URL + "/healthz"}},
		{"host, port and path", Check{ID: "hostport", Kind: KindHTTP, Target: host, Port: port, Path: "/healthz"}},
		{"path without a leading slash", Check{ID: "nolead", Kind: KindHTTP, Target: host, Port: port, Path: "healthz"}},
	}
	for _, tc := range cases {
		result := runCheck(context.Background(), tc.check, newHTTPClient())
		if result.Status != StatusOK || result.Detail != "" {
			t.Errorf("%s: runCheck(%+v) = %+v, want %s with an empty detail", tc.name, tc.check, result, StatusOK)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(paths) != len(cases) {
		t.Fatalf("server saw %d requests %v, want %d", len(paths), paths, len(cases))
	}
	for i, got := range paths {
		if got != "/healthz" {
			t.Errorf("request %d reached %q, want %q", i, got, "/healthz")
		}
	}
}

// probeBodySecret is what the target of the retention test answers with: a
// marker recognisable enough that any trace of it in a result would be visible.
const probeBodySecret = "probe-body-secret-7f3a"

// TestProbeHTTPNeverRetainsTheResponseBody proves a probe's answer stays a
// verdict: the response body appears in no field of the result, and the body is
// drained and closed so the connection returns to the pool for the next probe.
func TestProbeHTTPNeverRetainsTheResponseBody(t *testing.T) {
	t.Parallel()

	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(probeBodySecret))
	}))
	t.Cleanup(srv.Close)

	var dials atomic.Int64
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: MaxTimeout}

	check := Check{ID: "secret", Name: "secret-check", Kind: KindHTTP, Target: srv.URL}
	result := runCheck(context.Background(), check, client)
	if result.Status != StatusOK {
		t.Fatalf("probe of the secret-answering service = %+v, want %s", result, StatusOK)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("marshal %+v: %v", result, err)
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"Name", result.Name},
		{"Detail", result.Detail},
		{"marshalled JSON", string(encoded)},
	} {
		if strings.Contains(field.value, probeBodySecret) {
			t.Errorf("%s = %q, want no trace of the response body %q", field.name, field.value, probeBodySecret)
		}
	}

	// A second probe reuses the connection only when the first one drained and
	// closed its body: one dial for two probes.
	if second := runCheck(context.Background(), check, client); second.Status != StatusOK {
		t.Fatalf("second probe = %+v, want %s", second, StatusOK)
	}
	if got := requests.Load(); got != 2 {
		t.Errorf("server handled %d requests, want 2", got)
	}
	if got := dials.Load(); got != 1 {
		t.Errorf("client dialled %d times for two probes, want 1: the first response body was not drained and closed", got)
	}
}

// TestClassifyRequestTurnsFailuresIntoStableCodes covers the detail vocabulary
// an HTTP attempt maps to: a refused redirect chain is named on its own, a
// cancelled or expired context and a client timeout are timeouts, and anything
// else is a request failure.
func TestClassifyRequestTurnsFailuresIntoStableCodes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"redirect limit", fmt.Errorf("get: %w", errTooManyRedirects), detailTooManyRedirects},
		{"cancelled", fmt.Errorf("get: %w", context.Canceled), detailContextCancelled},
		{"deadline exceeded", fmt.Errorf("get: %w", context.DeadlineExceeded), detailTimeout},
		{"client timeout", &net.OpError{Op: "dial", Net: "tcp", Err: fixedTimeoutError{}}, detailTimeout},
		{"anything else", errors.New("connection reset by peer"), detailRequestFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := classifyRequest(tc.err); got != tc.want {
				t.Errorf("classifyRequest(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

// TestProbeProcessFindsThisProcessAndRefusesAbsentNames covers the process
// check against the host's own process table: the running test binary is found
// by the name the kernel reports for it, a name nothing runs under is reported
// as process_not_found, a unit suffix is stripped before the lookup, and a
// target that names nothing at all is invalid rather than a search for "".
func TestProbeProcessFindsThisProcessAndRefusesAbsentNames(t *testing.T) {
	t.Parallel()

	self, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatalf("process.NewProcess(%d): %v", os.Getpid(), err)
	}
	selfName, err := self.NameWithContext(context.Background())
	if err != nil {
		t.Fatalf("NameWithContext(%d): %v", os.Getpid(), err)
	}
	if selfName == "" {
		t.Fatal("NameWithContext returned an empty name for this process")
	}

	// Each process check that reaches the host's process table reads all of it
	// through /proc at the product's default two-second bound: the scan must
	// finish inside that bound, because a host running thousands of processes
	// would otherwise report a running process as down/timeout.
	found := runCheck(context.Background(), Check{ID: "self", Kind: KindProcess, Target: selfName}, newHTTPClient())
	if found.Status != StatusOK {
		t.Errorf("probe of this process by name %q = %+v, want %s", selfName, found, StatusOK)
	}
	if found.Name != "self" {
		t.Errorf("found probe Name = %q, want the check's id", found.Name)
	}

	// The same process named as a systemd unit: "name.service" watches for the
	// process called name, so an absent rule whose target is a unit resolves
	// without this package ever running systemctl.
	unit := selfName + ".service"
	started := time.Now()
	viaUnit := runCheck(context.Background(), Check{ID: "self-unit", Kind: KindProcess, Target: unit}, newHTTPClient())
	unitElapsed := time.Since(started)
	if viaUnit.Status != StatusOK || viaUnit.Detail != "" {
		t.Errorf("probe of unit %q = %+v, want %s with an empty detail", unit, viaUnit, StatusOK)
	}
	if unitElapsed > 2*time.Second {
		t.Errorf("probe of unit %q took %s, want a process-table scan to finish inside 2s", unit, unitElapsed)
	}
	t.Logf("process probe of %q = %s after %s", unit, viaUnit.Status, unitElapsed)

	// A name nothing runs under: nginx.service watches for the process named
	// nginx, and nothing here runs under that name.
	absent := "fleetview-probe-absent-process"
	for _, target := range []string{absent, absent + ".service"} {
		started := time.Now()
		result := runCheck(context.Background(), Check{ID: "absent", Kind: KindProcess, Target: target}, newHTTPClient())
		elapsed := time.Since(started)
		if result.Status != StatusDown || result.Detail != detailProcessNotFound {
			t.Errorf("probe of %q = %+v, want %s/%s", target, result, StatusDown, detailProcessNotFound)
		}
		if elapsed > 2*time.Second {
			t.Errorf("probe of %q took %s, want a process-table scan to finish inside 2s", target, elapsed)
		}
	}

	invalid := []Check{
		{ID: "empty", Kind: KindProcess},
		{ID: "blank", Kind: KindProcess, Target: "   "},
		{ID: "unit only", Kind: KindProcess, Target: ".service"},
	}
	for _, check := range invalid {
		result := runCheck(context.Background(), check, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailInvalidCheck {
			t.Errorf("runCheck(%+v) = %+v, want %s/%s", check, result, StatusDown, detailInvalidCheck)
		}
	}
}

// TestProbeProcessReportsACancelledContext proves a process check on a run that
// is already cancelled stops at the first process it would inspect and reports
// the cancellation rather than a missing process.
func TestProbeProcessReportsACancelledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := runCheck(ctx, Check{ID: "proc", Kind: KindProcess, Target: "init"}, newHTTPClient())
	if result.Status != StatusDown {
		t.Fatalf("cancelled process probe = %+v, want %s", result, StatusDown)
	}
	if result.Detail != detailContextCancelled {
		t.Errorf("cancelled process probe Detail = %q, want %q", result.Detail, detailContextCancelled)
	}
}

// TestProbeProcessReportsAnEnumerationFailure covers both arms of a failed
// process-table read: a table that cannot be opened is reported down with
// enumeration_failed — the detail no other probe path produces, so an operator
// can tell a broken host from a service that is not running — and the same
// unreadable table on a check whose context has already ended reports the
// cancellation it is, so an aborted probe is not mistaken for that fault.
//
// The table is unreadable because the check's context points the process-table
// root at a path that does not exist through gopsutil's own context override,
// the seam probeProcess resolves its root with: it reads the real /proc
// otherwise.
func TestProbeProcessReportsAnEnumerationFailure(t *testing.T) {
	t.Parallel()

	absentRoot := filepath.Join(t.TempDir(), "absent-proc-root")
	ctx := context.WithValue(context.Background(), gcommon.EnvKey, gcommon.EnvMap{
		gcommon.HostProcEnvKey: absentRoot,
	})

	result := runCheck(ctx, Check{ID: "proc", Name: "enumeration", Kind: KindProcess, Target: "nginx"}, newHTTPClient())
	if result.Status != StatusDown || result.Detail != detailEnumerationFailed {
		t.Errorf("process check on an unreadable process table = %+v, want %s/%s", result, StatusDown, detailEnumerationFailed)
	}
	if result.Name != "enumeration" {
		t.Errorf("process check on an unreadable process table Name = %q, want the check's name", result.Name)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	result = runCheck(cancelled, Check{ID: "proc-cancelled", Kind: KindProcess, Target: "nginx"}, newHTTPClient())
	if result.Status != StatusDown || result.Detail != detailContextCancelled {
		t.Errorf("cancelled process check on an unreadable process table = %+v, want %s/%s", result, StatusDown, detailContextCancelled)
	}
	if result.Name != "proc-cancelled" {
		t.Errorf("cancelled process check Name = %q, want the check's id", result.Name)
	}
}

// writeSyntheticProcEntry creates one pid directory in a synthetic process
// table. comm, exe and cmdline are written only when the caller supplies one,
// so an omitted file models a process that has exited or whose entry this user
// cannot read; args are written NUL terminated the way the kernel writes a
// command line.
func writeSyntheticProcEntry(t *testing.T, root, pid, comm, exe string, args ...string) {
	t.Helper()

	dir := filepath.Join(root, pid)
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("create synthetic pid directory %q: %v", dir, err)
	}
	if comm != "" {
		if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm+"\n"), 0o644); err != nil {
			t.Fatalf("write synthetic comm for pid %s: %v", pid, err)
		}
	}
	if exe != "" {
		if err := os.Symlink(exe, filepath.Join(dir, "exe")); err != nil {
			t.Fatalf("link synthetic exe for pid %s: %v", pid, err)
		}
	}
	if len(args) > 0 {
		cmdline := strings.Join(args, "\x00") + "\x00"
		if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(cmdline), 0o644); err != nil {
			t.Fatalf("write synthetic cmdline for pid %s: %v", pid, err)
		}
	}
}

// TestProbeProcessWalksASyntheticProcessTable drives a process check over a
// synthetic process table through the HOST_PROC context seam, so the three
// match arms, the path.Base handling of a trailing slash, the tolerance for
// pid entries that cannot be read and the full-file read behind a very long
// argv[0] are all pinned without depending on what the test host is running.
func TestProbeProcessWalksASyntheticProcessTable(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	// pid 10: only the kernel comm name carries the target.
	writeSyntheticProcEntry(t, root, "10", "nginx", "/usr/sbin/worker", "/usr/sbin/worker", "--flag")
	// pid 20: only the executable's basename carries the target.
	writeSyntheticProcEntry(t, root, "20", "shortcom", "/usr/bin/redis-server", "/usr/bin/other")
	// pid 30: only argv[0]'s basename carries the target.
	writeSyntheticProcEntry(t, root, "30", "shortcom", "/usr/bin/other", "/opt/argv0-only-target", "--flag")
	// pid 40: a trailing slash on the path still resolves to its basename.
	writeSyntheticProcEntry(t, root, "40", "shortcom", "/usr/bin/trailing-exe/", "/opt/trailing-argv0/")
	// pid 50: an entry with no readable files at all — an exited process, or one
	// whose files this user may not read. The scan skips it and carries on to
	// pid 60, which matches.
	if err := os.Mkdir(filepath.Join(root, "50"), 0o755); err != nil {
		t.Fatalf("create synthetic pid directory: %v", err)
	}
	writeSyntheticProcEntry(t, root, "60", "shortcom", "/usr/bin/other", "/opt/after-unreadable-target")
	// pid 70: argv[0] is longer than the read buffer, with its basename past
	// the buffer's end, so only the full-file read can match it.
	longArgv0 := "/" + strings.Repeat("p", 3*processReadBuffer) + "/long-argv0-target"
	writeSyntheticProcEntry(t, root, "70", "shortcom", "/usr/bin/other", longArgv0)
	// Entries the real table also carries that are not pids: a plain file, a
	// link, and a pid-named entry that is not a pid directory.
	if err := os.WriteFile(filepath.Join(root, "uptime"), []byte("10 20\n"), 0o644); err != nil {
		t.Fatalf("write synthetic uptime: %v", err)
	}
	if err := os.Symlink("10", filepath.Join(root, "self")); err != nil {
		t.Fatalf("link synthetic self: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "80"), []byte("not a pid directory\n"), 0o644); err != nil {
		t.Fatalf("write synthetic non-directory pid entry: %v", err)
	}

	probeCtx := func(ctx context.Context) context.Context {
		return context.WithValue(ctx, gcommon.EnvKey, gcommon.EnvMap{
			gcommon.HostProcEnvKey: root,
		})
	}

	cases := []struct {
		name   string
		target string
		status string
		detail string
	}{
		{name: "comm", target: "nginx", status: StatusOK, detail: ""},
		{name: "exe basename", target: "redis-server", status: StatusOK, detail: ""},
		{name: "argv0 basename", target: "argv0-only-target", status: StatusOK, detail: ""},
		{name: "trailing slash on exe", target: "trailing-exe", status: StatusOK, detail: ""},
		{name: "trailing slash on argv0", target: "trailing-argv0", status: StatusOK, detail: ""},
		{name: "unreadable pid entries skipped", target: "after-unreadable-target", status: StatusOK, detail: ""},
		{name: "long argv0 through the full read", target: "long-argv0-target", status: StatusOK, detail: ""},
		{name: "absent target", target: "fleetview-probe-absent-process", status: StatusDown, detail: detailProcessNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			started := time.Now()
			result := runCheck(probeCtx(context.Background()), Check{ID: tc.name, Name: tc.name, Kind: KindProcess, Target: tc.target}, newHTTPClient())
			elapsed := time.Since(started)
			if result.Status != tc.status || result.Detail != tc.detail {
				t.Errorf("process check for %q = %+v, want %s/%q", tc.target, result, tc.status, tc.detail)
			}
			if result.Name != tc.name {
				t.Errorf("process check for %q Name = %q, want %q", tc.target, result.Name, tc.name)
			}
			if elapsed > DefaultTimeout {
				t.Errorf("process check for %q took %s, want the scan inside the default %s bound", tc.target, elapsed, DefaultTimeout)
			}
		})
	}

	t.Run("cancelled context", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(probeCtx(context.Background()))
		cancel()
		result := runCheck(ctx, Check{ID: "cancelled", Name: "cancelled", Kind: KindProcess, Target: "nginx"}, newHTTPClient())
		if result.Status != StatusDown || result.Detail != detailContextCancelled {
			t.Errorf("cancelled synthetic process check = %+v, want %s/%s", result, StatusDown, detailContextCancelled)
		}
	})
}

// TestProcessMatchesReadsNameExeAndArgv covers the three places a process name
// can appear: a process with no readable names matches nothing, this process
// matches each of its own names, and a name it does not carry fails all three
// comparisons.
func TestProcessMatchesReadsNameExeAndArgv(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	if matchProcessNames("", "", "", "fleetview-probe-absent-process") {
		t.Error("matchProcessNames with no names = true, want false")
	}

	self, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatalf("process.NewProcess(%d): %v", os.Getpid(), err)
	}
	name, err := self.NameWithContext(ctx)
	if err != nil {
		t.Fatalf("NameWithContext(%d): %v", os.Getpid(), err)
	}
	exe, err := self.ExeWithContext(ctx)
	if err != nil {
		t.Fatalf("ExeWithContext(%d): %v", os.Getpid(), err)
	}
	argv, err := self.CmdlineSliceWithContext(ctx)
	if err != nil {
		t.Fatalf("CmdlineSliceWithContext(%d): %v", os.Getpid(), err)
	}
	var argv0 string
	if len(argv) > 0 {
		argv0 = argv[0]
	}

	// Each name carries the match on its own, since the three arms compare
	// against the target independently.
	if name != "" && !matchProcessNames(name, "", "", name) {
		t.Errorf("matchProcessNames(comm %q, %q) = false, want true", name, name)
	}
	if exe != "" && !matchProcessNames("", exe, "", path.Base(exe)) {
		t.Errorf("matchProcessNames(exe %q, %q) = false, want true", exe, path.Base(exe))
	}
	if argv0 != "" && !matchProcessNames("", "", argv0, path.Base(argv0)) {
		t.Errorf("matchProcessNames(argv0 %q, %q) = false, want true", argv0, path.Base(argv0))
	}
	if matchProcessNames(name, exe, argv0, "fleetview-probe-absent-process") {
		t.Error("matchProcessNames(self, absent name) = true, want false")
	}
}

// probeHelperMarker is the environment marker that turns a re-executed test
// binary into the helper process the long-name matching test starts. It is set
// only on that child's environment, never in this process and never through the
// environment of this process's own tests.
const probeHelperMarker = "FLEETVIEW_PROBE_HELPER"

// probeHelperReady is what the helper prints once it is running its own code.
// The test waits for this line rather than for a delay: before exec completes
// the child still carries the parent's comm, executable and command line, so a
// test that only slept could read the wrong process and prove nothing.
const probeHelperReady = "fleetview-probe-helper-ready"

// probeHelperLifetime bounds how long the helper lives. Its parent kills it at
// the end of the test, so this is only the ceiling that keeps a stray child
// from outliving a parent that died before its cleanup ran.
const probeHelperLifetime = 30 * time.Second

// probeHelperStartBound is how long the test waits for the helper's ready line
// before giving up. Starting a binary on a loaded host takes a fraction of a
// second, so this bound only fires when the exec itself failed.
const probeHelperStartBound = 30 * time.Second

// TestProbeHelperProcess is the body of the helper process, not a test of this
// package: the long-name matching test re-executes the test binary with
// probeHelperMarker set, and this test then reports ready on stdout and sleeps
// until its parent kills it. An ordinary run never sets the marker, so it skips
// and can never delay the suite.
func TestProbeHelperProcess(t *testing.T) {
	if os.Getenv(probeHelperMarker) != "1" {
		t.Skip("helper process body: re-executed by TestProbeProcessMatchesLongNamesThroughExeAndArgv0 only")
	}
	// Written straight to stdout, which is the pipe the parent reads: the
	// child's own testing.T never reports, because the parent kills it.
	fmt.Fprintln(os.Stdout, probeHelperReady)
	time.Sleep(probeHelperLifetime)
}

// copyExecutable writes a runnable copy of exe into the test's temporary
// directory under name, so a child process can be started from a file whose
// basename the test chooses. The kernel takes comm and /proc/pid/exe from the
// executed file, so copying is the only way to give a process an executable
// name longer than comm can hold.
func copyExecutable(t *testing.T, exe, name string) string {
	t.Helper()

	src, err := os.Open(exe)
	if err != nil {
		t.Fatalf("open %q: %v", exe, err)
	}
	defer src.Close()

	dest := filepath.Join(t.TempDir(), name)
	dst, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755)
	if err != nil {
		t.Fatalf("create %q: %v", dest, err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		t.Fatalf("copy %q to %q: %v", exe, dest, err)
	}
	if err := dst.Close(); err != nil {
		t.Fatalf("close %q: %v", dest, err)
	}
	return dest
}

// startProbeHelper starts a re-executed test binary as a child process whose
// executable path and argv[0] the caller chooses, and returns a handle on that
// child once its exec has completed. The child is killed and reaped when the
// test ends, so no helper outlives its test.
func startProbeHelper(t *testing.T, exePath, argv0 string) *process.Process {
	t.Helper()

	cmd := exec.Command(exePath, "-test.run=^TestProbeHelperProcess$")
	// cmd.Path keeps naming the file to execute while Args[0] becomes the
	// argv the child sees, which is what makes the two arms of
	// matchProcessNames separable: the kernel reads comm and /proc/pid/exe
	// from the executed file and cmdline[0] from argv.
	cmd.Args[0] = argv0
	cmd.Env = append(os.Environ(), probeHelperMarker+"=1")

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("helper %q stdout pipe: %v", exePath, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper %q with argv[0] %q: %v", exePath, argv0, err)
	}
	t.Cleanup(func() {
		// Kill, then Wait rather than Process.Wait: Wait also closes the
		// stdout pipe this process holds, so neither the pipe nor the child
		// outlives the test.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	// The ready line can only come from the exec'd image, so reading it is the
	// point at which /proc/<pid> belongs to the helper. Lines before it are
	// skipped, because the child's runtime may write its own output first.
	ready := make(chan bool, 1)
	go func() {
		reader := bufio.NewReader(stdout)
		for {
			line, err := reader.ReadString('\n')
			if strings.TrimSpace(line) == probeHelperReady {
				ready <- true
				return
			}
			if err != nil {
				ready <- false
				return
			}
		}
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatalf("helper %q with argv[0] %q exited before reporting ready", exePath, argv0)
		}
	case <-time.After(probeHelperStartBound):
		t.Fatalf("helper %q with argv[0] %q did not report ready within %s", exePath, argv0, probeHelperStartBound)
	}

	child, err := process.NewProcess(int32(cmd.Process.Pid))
	if err != nil {
		t.Fatalf("process.NewProcess(%d): %v", cmd.Process.Pid, err)
	}
	return child
}

// TestProbeProcessMatchesLongNamesThroughExeAndArgv0 covers the two arms of
// matchProcessNames that a name longer than the kernel's 15-character comm
// field depends on: one child process matches only through the executable's
// basename and another only through argv[0], and each answers ok. Linux
// truncates comm, so a "process not running" rule naming a long process would
// match nothing and fire on a running service if either arm regressed; each
// case proves which arm matched by asserting the other two attributes do not
// carry the target.
func TestProbeProcessMatchesLongNamesThroughExeAndArgv0(t *testing.T) {
	t.Parallel()

	selfExe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable(): %v", err)
	}

	// Both targets are longer than comm can hold, so neither can ever match
	// through NameWithContext.
	const (
		exeTarget   = "fleetview-probe-exe-only-target"
		argv0Target = "fleetview-probe-argv0-only-target"
		otherName   = "fleetview-probe-argv0-other"
	)

	cases := []struct {
		name     string
		exePath  string
		argv0    string
		target   string
		matchArm string
	}{
		{
			// The copied binary runs under a name longer than comm holds, with
			// a different argv[0]: comm keeps the first 15 characters of the
			// copied name ("fleetview-probe") and argv[0] is otherName, so only
			// the executable's basename can carry the target.
			name:     "executable basename",
			exePath:  copyExecutable(t, selfExe, exeTarget),
			argv0:    otherName,
			target:   exeTarget,
			matchArm: "exe",
		},
		{
			// The test binary itself under a long argv[0]: comm and
			// /proc/<pid>/exe keep the test binary's own names, so only argv[0]
			// can carry the target.
			name:     "argv0 basename",
			exePath:  selfExe,
			argv0:    filepath.Join(t.TempDir(), argv0Target),
			target:   argv0Target,
			matchArm: "argv0",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			child := startProbeHelper(t, tc.exePath, tc.argv0)
			pid := child.Pid

			comm, err := child.NameWithContext(ctx)
			if err != nil {
				t.Fatalf("NameWithContext(%d): %v", pid, err)
			}
			exe, err := child.ExeWithContext(ctx)
			if err != nil {
				t.Fatalf("ExeWithContext(%d): %v", pid, err)
			}
			argv, err := child.CmdlineSliceWithContext(ctx)
			if err != nil {
				t.Fatalf("CmdlineSliceWithContext(%d): %v", pid, err)
			}
			if len(argv) == 0 || argv[0] == "" {
				t.Fatalf("CmdlineSliceWithContext(%d) = %v, want a non-empty argv[0]", pid, argv)
			}

			// comm must never carry a target this long: if it did, the case
			// would pass through the arm it is meant to exclude.
			if comm == tc.target {
				t.Fatalf("helper %d reports comm %q equal to the target, so the comm arm matches and this case proves nothing", pid, comm)
			}
			exeBase := path.Base(exe)
			argv0Base := path.Base(argv[0])
			switch tc.matchArm {
			case "exe":
				if exeBase != tc.target {
					t.Fatalf("helper %d executable basename = %q, want %q", pid, exeBase, tc.target)
				}
				if argv0Base == tc.target {
					t.Fatalf("helper %d argv[0] basename = %q equals the target, so the argv[0] arm matches too and this case proves nothing", pid, argv0Base)
				}
			case "argv0":
				if argv0Base != tc.target {
					t.Fatalf("helper %d argv[0] basename = %q, want %q", pid, argv0Base, tc.target)
				}
				if exeBase == tc.target {
					t.Fatalf("helper %d executable basename = %q equals the target, so the exe arm matches too and this case proves nothing", pid, exeBase)
				}
			}

			if !matchProcessNames(comm, exe, argv[0], tc.target) {
				t.Errorf("matchProcessNames(%q, %q, %q, %q) = false, want true: only the %s arm carries the target", comm, exe, argv[0], tc.target, tc.matchArm)
			}
			// The scan behind a process check covers the whole table at the
			// product's default two-second bound, and must finish inside it:
			// the match this case pins may not turn into a vanished timeout.
			result := runCheck(ctx, Check{ID: tc.name, Kind: KindProcess, Target: tc.target}, newHTTPClient())
			if result.Status != StatusOK || result.Detail != "" {
				t.Errorf("probe of long-named process %q = %+v, want %s with an empty detail", tc.target, result, StatusOK)
			}
			if result.Name != tc.name {
				t.Errorf("probe of %q Name = %q, want the check's id %q", tc.target, result.Name, tc.name)
			}
		})
	}

	// A long target that names nothing still fails all three arms, so the two
	// matches above are not a blanket "any long name matches".
	absent := "fleetview-probe-absent-long-process-name"
	result := runCheck(context.Background(), Check{ID: "absent-long", Kind: KindProcess, Target: absent}, newHTTPClient())
	if result.Status != StatusDown || result.Detail != detailProcessNotFound {
		t.Errorf("probe of absent long name %q = %+v, want %s/%s", absent, result, StatusDown, detailProcessNotFound)
	}
}

// TestRunReportsAnUnsupportedKindDown proves an unknown check kind is a
// configuration fault that is reported down with its own detail, never as a
// healthy check and never as an error the caller has to translate. An unset
// kind is the same fault: nothing is probed for a check that names no probe.
func TestRunReportsAnUnsupportedKindDown(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"smoke", "icmp", ""} {
		results := Run(context.Background(), []Check{{ID: "odd", Kind: kind, Target: "127.0.0.1"}})
		if len(results) != 1 {
			t.Fatalf("kind %q: Run returned %d results, want 1", kind, len(results))
		}
		if results[0].Status != StatusDown || results[0].Detail != detailUnsupportedKind {
			t.Errorf("kind %q: result = %+v, want %s/%s", kind, results[0], StatusDown, detailUnsupportedKind)
		}
		if results[0].Name != "odd" {
			t.Errorf("kind %q: Name = %q, want the check's id", kind, results[0].Name)
		}
	}
}

// TestRunReturnsEveryResultInInputOrder runs a slow check first, then fast
// checks of each kind, and proves results[i] belongs to checks[i] whatever the
// checks took: the fast ones finish first and must still land in their own
// slots.
func TestRunReturnsEveryResultInInputOrder(t *testing.T) {
	t.Parallel()

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(slow.Close)
	fast, _ := loadServer(t, time.Millisecond)

	self, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatalf("process.NewProcess(%d): %v", os.Getpid(), err)
	}
	selfName, err := self.NameWithContext(context.Background())
	if err != nil {
		t.Fatalf("NameWithContext(%d): %v", os.Getpid(), err)
	}

	// The process check reads the host's whole process table at the product's
	// default two-second bound: the scan runs inside that bound, so the result
	// this test pins is ok rather than a timeout.
	checks := []Check{
		{ID: "slow", Kind: KindHTTP, Target: slow.URL},
		{ID: "fast", Kind: KindHTTP, Target: fast.URL},
		{ID: "tcp", Kind: KindTCP, Target: "127.0.0.1", Port: listenerOn(t)},
		{ID: "process", Kind: KindProcess, Target: selfName},
	}
	wantStatuses := []string{StatusOK, StatusOK, StatusOK, StatusOK}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	results := Run(ctx, checks)

	for i, check := range checks {
		if results[i].Name != check.ID {
			t.Errorf("results[%d].Name = %q, want %q", i, results[i].Name, check.ID)
		}
		if results[i].Status != wantStatuses[i] {
			t.Errorf("results[%d] (%s) = %+v, want %s", i, check.ID, results[i], wantStatuses[i])
		}
	}

	// A nil context selects context.Background rather than panicking.
	if got := Run(nil, checks[:1]); len(got) != 1 || got[0].Status != StatusOK {
		t.Errorf("Run(nil ctx, slow check) = %+v, want one %s result", got, StatusOK)
	}
}

// TestRunAbortsMidFlightAndReportsEveryCheckDown cancels a run while its checks
// are in flight and proves the contract still holds: one result per check, in
// input order, each with a non-empty status and a reason.
func TestRunAbortsMidFlightAndReportsEveryCheckDown(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	checks := make([]Check, 4)
	for i := range checks {
		name := "check-" + strconv.Itoa(i)
		checks[i] = Check{ID: name, Name: name, Kind: KindHTTP, Target: srv.URL, Timeout: time.Second}
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	results := Run(ctx, checks)
	for i := range checks {
		if results[i].Name != checks[i].Name {
			t.Errorf("results[%d].Name = %q, want %q", i, results[i].Name, checks[i].Name)
		}
		if results[i].Status == "" {
			t.Errorf("results[%d].Status is empty, want a non-empty status", i)
		}
		if results[i].Status != StatusOK && results[i].Detail == "" {
			t.Errorf("results[%d] = %+v, want a detail explaining the failure", i, results[i])
		}
	}
}

// fifoReleaseOnce returns a function that opens the FIFO at path for writing
// and closes it again, which is what ends the blocking open a probe worker is
// stuck in. It runs at most once and is safe to call from a cleanup, so a
// failed assertion in the test that owns the FIFO cannot leave that worker
// blocked for the life of the test binary.
func fifoReleaseOnce(t *testing.T, path string) func() {
	t.Helper()

	var once sync.Once
	return func() {
		once.Do(func() {
			// Opening for writing pairs with the worker's blocked read-open:
			// the two opens complete together, and the worker's attempt to
			// list the FIFO as a process table then fails, because a FIFO is
			// not a directory.
			writer, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Logf("release the blocked probe on %q: %v", path, err)
				return
			}
			_ = writer.Close()
		})
	}
}

// TestRunGuardEndsARunWhoseProbeOutlivesItsTimeout proves Run's guard timer is
// what ends a run whose check outlives its own timeout: the check is reported
// down with the guard's own detail, and the run returns at the guard instead of
// waiting for the probe.
//
// Why a FIFO as the process table: every probe path in this package honours its
// context, so no ordinary check can outlive the timeout runCheck derives for
// it. Opening a FIFO for reading blocks in the kernel until a writer opens it
// and ignores the context deadline, which is what makes a real KindProcess
// check block past its timeout when the process table root is pointed at the
// FIFO through the context override procRoot resolves it from.
func TestRunGuardEndsARunWhoseProbeOutlivesItsTimeout(t *testing.T) {
	t.Parallel()

	blockedRoot := filepath.Join(t.TempDir(), "blocked-proc-root")
	if err := syscall.Mkfifo(blockedRoot, 0o600); err != nil {
		t.Fatalf("mkfifo %q: %v", blockedRoot, err)
	}
	release := fifoReleaseOnce(t, blockedRoot)
	// Registered after TempDir, so it runs before it: the worker is unblocked
	// while the FIFO it is opening still exists.
	t.Cleanup(release)

	ctx := context.WithValue(context.Background(), gcommon.EnvKey, gcommon.EnvMap{
		gcommon.HostProcEnvKey: blockedRoot,
	})

	const timeout = 500 * time.Millisecond
	check := Check{ID: "blocked-proc", Name: "blocked proc", Kind: KindProcess, Target: "nginx", Timeout: timeout}

	started := time.Now()
	results := Run(ctx, []Check{check})
	elapsed := time.Since(started)
	// Let the worker's open return, so its goroutine ends here rather than
	// outliving the test.
	release()

	if len(results) != 1 {
		t.Fatalf("Run returned %d results for 1 check", len(results))
	}
	// The guard fires one check timeout plus guardMargin after the run starts,
	// so a run that ended sooner was not ended by the guard.
	if elapsed < timeout+guardMargin {
		t.Errorf("run of a blocked check ended after %s, want at least %s: the guard is what ends a probe stuck past its timeout", elapsed, timeout+guardMargin)
	}
	if elapsed > 5*time.Second {
		t.Errorf("run of a blocked check took %s, want the guard to end it promptly", elapsed)
	}
	if results[0].Status != StatusDown || results[0].Detail != detailDeadlineExceeded {
		t.Errorf("results[0] = %+v, want %s/%s", results[0], StatusDown, detailDeadlineExceeded)
	}
	if results[0].Name != check.Name {
		t.Errorf("results[0].Name = %q, want %q", results[0].Name, check.Name)
	}
	t.Logf("guard ended the run after %s: %s/%s", elapsed, results[0].Status, results[0].Detail)
}

// cancelledWithoutDone is a context.Context that reports itself cancelled while
// its Done channel is nil. Run reads both: the done branch consults ctx.Err()
// and the cancellation branch waits on ctx.Done(), and Go's select picks at
// random between two ready cases, so a real cancellation cannot pin which
// branch reports the abort. With Done nil the done branch is the only ready
// case, which is what lets a test produce the cancelled detail from that branch
// alone.
type cancelledWithoutDone struct{}

func (cancelledWithoutDone) Deadline() (time.Time, bool) { return time.Time{}, false }
func (cancelledWithoutDone) Done() <-chan struct{}       { return nil }
func (cancelledWithoutDone) Err() error                  { return context.Canceled }
func (cancelledWithoutDone) Value(any) any               { return nil }

// TestRunDoneBranchReportsACancelledContext covers the other half of Run's abort
// handling: a run whose workers left every check unpublished because the context
// was already cancelled is reported down as cancelled for each check, with the
// check's name, when the done branch is the only case ready.
func TestRunDoneBranchReportsACancelledContext(t *testing.T) {
	t.Parallel()

	srv, _ := loadServer(t, time.Millisecond)
	checks := httpChecks(4, srv.URL)
	for i := range checks {
		checks[i].Timeout = time.Second
	}

	results := Run(cancelledWithoutDone{}, checks)
	if len(results) != len(checks) {
		t.Fatalf("Run returned %d results for %d checks", len(results), len(checks))
	}
	for i := range checks {
		if results[i].Status != StatusDown || results[i].Detail != detailContextCancelled {
			t.Errorf("results[%d] = %+v, want %s/%s", i, results[i], StatusDown, detailContextCancelled)
		}
		if results[i].Name != checks[i].Name {
			t.Errorf("results[%d].Name = %q, want %q", i, results[i].Name, checks[i].Name)
		}
	}
}

// TestContextDetailNamesTheReason covers the detail vocabulary for a context
// that has ended: a cancelled caller and an expired deadline are named for what
// they are, and anything else falls back to the deadline code.
func TestContextDetailNamesTheReason(t *testing.T) {
	t.Parallel()

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if got := contextDetail(cancelled); got != detailContextCancelled {
		t.Errorf("contextDetail(cancelled) = %q, want %q", got, detailContextCancelled)
	}

	expired, expire := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expire()
	if got := contextDetail(expired); got != detailTimeout {
		t.Errorf("contextDetail(expired) = %q, want %q", got, detailTimeout)
	}

	if got := contextDetail(context.Background()); got != detailDeadlineExceeded {
		t.Errorf("contextDetail(live context) = %q, want %q", got, detailDeadlineExceeded)
	}
}

// TestResultNameAndElapsedMS covers the two small helpers every result is built
// through: a result is never anonymous, and a latency is never negative.
func TestResultNameAndElapsedMS(t *testing.T) {
	t.Parallel()

	if got := resultName(Check{ID: "id", Name: "name"}); got != "name" {
		t.Errorf("resultName(named check) = %q, want %q", got, "name")
	}
	if got := resultName(Check{ID: "id"}); got != "id" {
		t.Errorf("resultName(unnamed check) = %q, want the id", got)
	}

	if got := elapsedMS(time.Now().Add(time.Minute)); got != 0 {
		t.Errorf("elapsedMS(start in the future) = %d, want 0", got)
	}
	if got := elapsedMS(time.Now().Add(-2 * time.Second)); got < 1900 {
		t.Errorf("elapsedMS(2s ago) = %d, want at least 1900", got)
	}
}

// TestRunKeepsEveryCheckInItsOwnPosition mixes kinds and outcomes in one run and
// proves results[i] belongs to checks[i] whatever each check produced: the
// collector merges the results into the report positionally.
func TestRunKeepsEveryCheckInItsOwnPosition(t *testing.T) {
	t.Parallel()

	notFound := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(notFound.Close)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(healthy.Close)

	// The process check scans the host's whole process table at the product's
	// default two-second bound: the scan finishes inside that bound, so an
	// absent process reports process_not_found rather than a timeout.
	checks := []Check{
		{ID: "tcp-ok", Name: "tcp-ok", Kind: KindTCP, Target: "127.0.0.1", Port: listenerOn(t)},
		{ID: "http-404", Name: "http-404", Kind: KindHTTP, Target: notFound.URL},
		{ID: "process-absent", Name: "process-absent", Kind: KindProcess, Target: "fleetview-probe-absent-process"},
		{ID: "unknown-kind", Name: "unknown-kind", Kind: "icmp", Target: "127.0.0.1"},
		{ID: "http-ok", Name: "http-ok", Kind: KindHTTP, Target: healthy.URL},
	}
	want := []struct {
		status string
		detail string
	}{
		{StatusOK, ""},
		{StatusDegraded, "http_404"},
		{StatusDown, detailProcessNotFound},
		{StatusDown, detailUnsupportedKind},
		{StatusOK, ""},
	}

	results := Run(context.Background(), checks)
	if len(results) != len(checks) {
		t.Fatalf("Run returned %d results for %d checks", len(results), len(checks))
	}
	for i := range checks {
		if results[i].Name != checks[i].Name {
			t.Errorf("results[%d].Name = %q, want %q", i, results[i].Name, checks[i].Name)
		}
		if results[i].Status != want[i].status || results[i].Detail != want[i].detail {
			t.Errorf("results[%d] (%s) = %+v, want %s/%q", i, checks[i].Name, results[i], want[i].status, want[i].detail)
		}
	}

	// A nil context selects context.Background rather than panicking, and still
	// answers one result per check.
	if got := Run(nil, checks); len(got) != len(checks) {
		t.Errorf("Run(nil ctx) returned %d results, want %d", len(got), len(checks))
	}
}

// TestRunStartsEveryCheckBeforeWaiting proves a run is bounded by the largest
// check timeout and never by the sum of them: five checks against a service
// that answers only once all five requests are in flight at once. A run that
// executed its checks one after another would never reach the gate, and every
// check would be reported down.
func TestRunStartsEveryCheckBeforeWaiting(t *testing.T) {
	t.Parallel()

	const width = 5
	var arrived atomic.Int64
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if arrived.Add(1) == width {
			close(gate)
		}
		select {
		case <-gate:
			w.WriteHeader(http.StatusOK)
		case <-time.After(500 * time.Millisecond):
			// Reached only when the probes run one after another.
			w.WriteHeader(http.StatusGatewayTimeout)
		}
	}))
	t.Cleanup(srv.Close)

	checks := make([]Check, width)
	for i := range checks {
		name := "concurrent-" + strconv.Itoa(i)
		checks[i] = Check{ID: name, Name: name, Kind: KindHTTP, Target: srv.URL, Timeout: time.Second}
	}

	started := time.Now()
	results := Run(context.Background(), checks)
	elapsed := time.Since(started)

	if len(results) != len(checks) {
		t.Fatalf("Run returned %d results for %d checks", len(results), len(checks))
	}
	for i := range checks {
		if results[i].Status != StatusOK || results[i].Detail != "" {
			t.Errorf("results[%d] (%s) = %+v, want %s: the checks did not run concurrently", i, checks[i].Name, results[i], StatusOK)
		}
	}
	if elapsed > time.Second {
		t.Errorf("run of %d concurrent checks took %s, want less than the largest check timeout of 1s", width, elapsed)
	}
	t.Logf("%d concurrent checks took %s; serial execution would cost at least %s", width, elapsed, width*500*time.Millisecond)
}

// TestResultJSONShape pins the wire form of a result in the report: a healthy
// check carries exactly name, status and latency_ms, and a check that is not ok
// carries its detail code beside them.
func TestResultJSONShape(t *testing.T) {
	t.Parallel()

	healthy := Result{Name: "nginx", Status: StatusOK, LatencyMS: 4}
	encoded, err := json.Marshal(healthy)
	if err != nil {
		t.Fatalf("marshal %+v: %v", healthy, err)
	}
	if want := `{"name":"nginx","status":"ok","latency_ms":4}`; string(encoded) != want {
		t.Errorf("ok result marshals as %s, want %s", encoded, want)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatalf("unmarshal %s: %v", encoded, err)
	}
	if len(fields) != 3 {
		t.Errorf("ok result carries %d keys %v, want exactly name, status and latency_ms", len(fields), fields)
	}
	for _, key := range []string{"name", "status", "latency_ms"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("ok result is missing the %q key: %s", key, encoded)
		}
	}
	if _, ok := fields["detail"]; ok {
		t.Errorf("ok result carries a detail key: %s", encoded)
	}

	failed := Result{Name: "nginx", Status: StatusDown, LatencyMS: 12, Detail: detailConnectionRefused}
	encoded, err = json.Marshal(failed)
	if err != nil {
		t.Fatalf("marshal %+v: %v", failed, err)
	}
	if want := `{"name":"nginx","status":"down","latency_ms":12,"detail":"connection_refused"}`; string(encoded) != want {
		t.Errorf("down result marshals as %s, want %s", encoded, want)
	}
}
