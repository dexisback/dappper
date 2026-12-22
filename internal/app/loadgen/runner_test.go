// NEW: Unit tests for the reusable HTTP workload runner.
package loadgen

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewRunnerValidation(t *testing.T) {
	if _, err := NewRunner("", nil); err == nil {
		t.Fatal("expected error for empty URL")
	}
	if _, err := NewRunner("not-a-url", nil); err == nil {
		t.Fatal("expected error for invalid URL")
	}
}

func TestExecuteOnce(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/search" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		q := r.URL.Query().Get("q")
		if q == "fail" {
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"P001"},{"id":"P002"}]`))
	}))
	defer gw.Close()

	runner, err := NewRunner(gw.URL, gw.Client())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if _, err := runner.ExecuteOnce(context.Background(), "   ", time.Second); err == nil {
		t.Fatal("expected error for empty query")
	}

	res, err := runner.ExecuteOnce(context.Background(), "keyboard", time.Second)
	if err != nil {
		t.Fatalf("ExecuteOnce failed: %v", err)
	}
	if res.StatusCode != http.StatusOK || res.ResultCount != 2 {
		t.Fatalf("unexpected ExecuteOnce result: %+v", res)
	}

	failRes, err := runner.ExecuteOnce(context.Background(), "fail", time.Second)
	if err == nil {
		t.Fatal("expected error when Gateway returns 502")
	}
	if failRes.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected status 502, got %d", failRes.StatusCode)
	}
}

func TestRunBlockingRotatesQueriesAndCountsFailures(t *testing.T) {
	var mu sync.Mutex
	seen := make(map[string]int)

	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		mu.Lock()
		seen[q]++
		mu.Unlock()
		if q == "bad" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer gw.Close()

	runner, err := NewRunner(gw.URL, gw.Client())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	snap, err := runner.RunBlocking(context.Background(), JobConfig{
		Mode:          "misses",
		Queries:       []string{"keyboard", "bad"},
		TotalRequests: 6,
		Concurrency:   3,
	})
	if err != nil {
		t.Fatalf("RunBlocking: %v", err)
	}

	if snap.Sent != 6 || snap.Succeeded != 3 || snap.Failed != 3 {
		t.Fatalf("unexpected counts: %+v", snap)
	}
	if snap.LastError == "" {
		t.Fatal("expected LastError to be populated")
	}
	mu.Lock()
	defer mu.Unlock()
	if seen["keyboard"] != 3 || seen["bad"] != 3 {
		t.Fatalf("expected balanced query rotation, got %+v", seen)
	}
}

func TestStartAndStopSustainedLoad(t *testing.T) {
	var hits atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer gw.Close()

	runner, err := NewRunner(gw.URL, gw.Client())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	snap, err := runner.Start(JobConfig{
		Mode:        "sustained",
		Queries:     []string{"keyboard"},
		Concurrency: 2,
		Interval:    5 * time.Millisecond,
		Sustained:   true,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !snap.Active || !snap.Sustained {
		t.Fatalf("expected active sustained job, got %+v", snap)
	}

	// Reject overlapping start while job is active.
	if _, err := runner.Start(JobConfig{
		Queries:       []string{"mouse"},
		TotalRequests: 1,
		Concurrency:   1,
	}); err == nil {
		t.Fatal("expected error starting a second concurrent job")
	}

	deadline := time.Now().Add(time.Second)
	for hits.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if hits.Load() < 4 {
		t.Fatalf("expected sustained job to send >= 4 requests, got %d", hits.Load())
	}

	stopped := runner.Stop()
	if stopped.Active {
		t.Fatalf("expected job to be inactive after Stop, got %+v", stopped)
	}
	if stopped.InFlight != 0 {
		t.Fatalf("expected 0 in-flight requests after Stop, got %d", stopped.InFlight)
	}
}
