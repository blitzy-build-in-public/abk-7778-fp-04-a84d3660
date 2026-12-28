package probe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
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
// status.
func TestRunCancelledContextReportsEveryCheckDown(t *testing.T) {
	srv, _ := loadServer(t, time.Millisecond)
	checks := httpChecks(3, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	results := Run(ctx, checks)

	if len(results) != len(checks) {
		t.Fatalf("got %d results for %d checks", len(results), len(checks))
	}
	for i := range results {
		if results[i].Status != StatusDown {
			t.Fatalf("results[%d].Status = %q, want %q", i, results[i].Status, StatusDown)
		}
		if results[i].Detail == "" {
			t.Fatalf("results[%d] carries no detail: %+v", i, results[i])
		}
		if results[i].Name != checks[i].Name {
			t.Fatalf("results[%d].Name = %q, want %q", i, results[i].Name, checks[i].Name)
		}
	}
	t.Logf("cancelled run reported %s/%s", results[0].Status, results[0].Detail)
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
	}
	results := Run(nil, nil)
	if results == nil || len(results) != 0 {
		t.Fatalf("Run(nil ctx) = %v, want a non-nil empty slice", results)
	}
}
