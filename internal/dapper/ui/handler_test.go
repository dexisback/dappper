package ui

import (
	"bytes" // NEW: Send JSON bodies to workload endpoints in tests.
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic" // NEW: Count real HTTP requests reaching test Gateway.
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/app/loadgen" // NEW: Decode workload responses.
	"github.com/dexisback/dappper/internal/dapper/dapi"
	"github.com/dexisback/dappper/internal/dapper/recording"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

type fakeReader struct {
	records []recording.SpanRecord
	err     error
}

func (f *fakeReader) GetTrace(
	ctx context.Context,
	traceID uint64,
) ([]recording.SpanRecord, error) {
	return f.records, f.err
}

type fakeFinder struct {
	records []recording.SpanRecord
	err     error
}

func (f *fakeFinder) FindSpans(
	ctx context.Context,
	start, end time.Time,
	limit int,
) ([]recording.SpanRecord, error) {
	return f.records, f.err
}

func newTestHandler(
	t *testing.T,
	reader *fakeReader,
	finder *fakeFinder,
) *Handler {
	t.Helper()

	query, err := dapi.NewQueryService(reader)
	if err != nil {
		t.Fatal(err)
	}

	index, err := dapi.NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	handler, err := NewHandler(query, index)
	if err != nil {
		t.Fatal(err)
	}

	return handler
}

func TestGetTrace(t *testing.T) {
	reader := &fakeReader{
		records: []recording.SpanRecord{
			{
				TraceID:   123,
				SpanID:    456,
				Name:      "GET /search",
				StartTime: time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC),
			},
		},
	}

	handler := newTestHandler(t, reader, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/traces/123",
		nil,
	)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	var result trace.Trace
	if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	if result.TraceID != 123 {
		t.Errorf("expected trace ID 123, got %d", result.TraceID)
	}

	if len(result.Spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(result.Spans))
	}

	if result.Spans[0].Name != "GET /search" {
		t.Errorf("unexpected span name: %s", result.Spans[0].Name)
	}
}

func TestGetTraceInvalidID(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/traces/invalid", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, rec.Code)
	}
}

func TestGetTraceStorageError(t *testing.T) {
	reader := &fakeReader{
		err: errors.New("storage unavailable"),
	}

	handler := newTestHandler(t, reader, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/traces/123", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusInternalServerError,
			rec.Code,
		)
	}
}

func TestFindTraces(t *testing.T) {
	start := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	finder := &fakeFinder{
		records: []recording.SpanRecord{
			{
				TraceID:   123,
				SpanID:    1,
				StartTime: start.Add(time.Minute),
				EndTime:   start.Add(2 * time.Minute),
			},
			{
				TraceID:   123,
				SpanID:    2,
				StartTime: start.Add(2 * time.Minute),
				EndTime:   start.Add(3 * time.Minute),
			},
			{
				TraceID:   456,
				SpanID:    3,
				StartTime: start.Add(5 * time.Minute),
				EndTime:   start.Add(6 * time.Minute),
			},
		},
	}

	handler := newTestHandler(t, &fakeReader{}, finder)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano) +
		"&limit=10"

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	var result []dapi.TraceSummary
	if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	if len(result) != 2 {
		t.Fatalf("expected 2 trace summaries, got %d", len(result))
	}

	if result[0].TraceID != 456 {
		t.Errorf("expected newest trace first (456), got %d", result[0].TraceID)
	}

	if result[1].TraceID != 123 {
		t.Errorf("expected second trace ID 123, got %d", result[1].TraceID)
	}

	if result[1].SpanCount != 2 {
		t.Errorf("expected 2 spans in trace 123, got %d", result[1].SpanCount)
	}
}

func TestFindTracesInvalidParameters(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{
			name: "missing start",
			url:  "/api/traces?end=2026-12-22T11:00:00Z",
		},
		{
			name: "invalid start",
			url:  "/api/traces?start=invalid&end=2026-12-22T11:00:00Z",
		},
		{
			name: "invalid end",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=invalid",
		},
		{
			name: "invalid limit",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=abc",
		},
		{
			name: "non-positive limit",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

			mux := http.NewServeMux()
			handler.RegisterRoutes(mux)

			req := httptest.NewRequest(http.MethodGet, tt.url, nil)
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf(
					"expected status %d, got %d",
					http.StatusBadRequest,
					rec.Code,
				)
			}
		})
	}
}

func TestFindTracesStorageError(t *testing.T) {
	finder := &fakeFinder{
		err: errors.New("storage unavailable"),
	}

	handler := newTestHandler(t, &fakeReader{}, finder)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusInternalServerError,
			rec.Code,
		)
	}
}

func TestFindTracesDefaultLimit(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
}

func TestFindTracesRejectsNegativeLimit(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano) +
		"&limit=" +
		strconv.Itoa(-1)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, rec.Code)
	}
}

func TestServeUI(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	contentType := rec.Header().Get("Content-Type")
	if contentType != "text/html; charset=utf-8" {
		t.Errorf("unexpected content type: %s", contentType)
	}

	if !strings.Contains(rec.Body.String(), "Dapper Trace Viewer") {
		t.Error("expected dashboard HTML in response")
	}
}

func TestServeUIRejectsUnknownPath(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/unknown", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected status %d, got %d", http.StatusNotFound, rec.Code)
	}
}

// NEW: Verify non-loopback gateway URLs are rejected so the dashboard cannot trigger arbitrary hosts.
func TestWithGatewayURLRejectsNonLocalTargets(t *testing.T) {
	query, _ := dapi.NewQueryService(&fakeReader{})
	index, _ := dapi.NewIndexService(&fakeFinder{})

	if _, err := NewHandler(query, index, WithGatewayURL("https://example.com")); err == nil {
		t.Fatal("expected error for non-loopback gateway URL")
	}

	if _, err := NewHandler(query, index, WithGatewayURL("ftp://localhost:8080")); err == nil {
		t.Fatal("expected error for non-http scheme")
	}

	h, err := NewHandler(query, index, WithGatewayURL("http://127.0.0.1:8080"))
	if err != nil {
		t.Fatalf("expected loopback URL to succeed: %v", err)
	}
	h.Close()
}

// NEW: Verify GET /api/config exposes system metadata and honest capability flags.
func TestGetConfig(t *testing.T) {
	query, _ := dapi.NewQueryService(&fakeReader{})
	index, _ := dapi.NewIndexService(&fakeFinder{})

	handler, err := NewHandler(
		query,
		index,
		WithGatewayURL("http://127.0.0.1:18080"),
		WithSystemConfig(SystemConfig{
			QueryAddr:            "127.0.0.1:8086",
			RuntimeSampleRate:    0.25,
			CollectionSampleRate: 0.5,
		}),
	)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer handler.Close()

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/config", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	var cfg SystemConfig
	if err := json.NewDecoder(rec.Body).Decode(&cfg); err != nil {
		t.Fatalf("decode config: %v", err)
	}

	if cfg.GatewayURL != "http://127.0.0.1:18080" || cfg.RuntimeSampleRate != 0.25 || cfg.CollectionSampleRate != 0.5 {
		t.Fatalf("unexpected config payload: %+v", cfg)
	}

	var hasImpl, hasUnimpl bool
	for _, cap := range cfg.Capabilities {
		if cap.Implemented {
			hasImpl = true
		} else {
			hasUnimpl = true
		}
	}
	if !hasImpl || !hasUnimpl {
		t.Fatalf("expected both implemented and unimplemented capability entries, got %+v", cfg.Capabilities)
	}
}

// NEW: Verify POST /api/workload/search executes real requests against Gateway and surfaces errors.
func TestWorkloadSearchEndpoint(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("q") == "fail" {
			http.Error(w, "upstream failure", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"P001","name":"Mechanical Keyboard"}]`))
	}))
	defer gw.Close()

	query, _ := dapi.NewQueryService(&fakeReader{})
	index, _ := dapi.NewIndexService(&fakeFinder{})

	handler, err := NewHandler(query, index, WithGatewayURL(gw.URL), WithWorkloadClient(gw.Client()))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer handler.Close()

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	// Empty query rejected with 400.
	badReq := httptest.NewRequest(http.MethodPost, "/api/workload/search", bytes.NewBufferString(`{"query":"   "}`))
	badRec := httptest.NewRecorder()
	mux.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for blank query, got %d", badRec.Code)
	}

	// Valid search forwards to Gateway and returns SingleResult.
	okReq := httptest.NewRequest(http.MethodPost, "/api/workload/search", bytes.NewBufferString(`{"query":"keyboard"}`))
	okRec := httptest.NewRecorder()
	mux.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", okRec.Code, okRec.Body.String())
	}

	var result loadgen.SingleResult
	if err := json.NewDecoder(okRec.Body).Decode(&result); err != nil {
		t.Fatalf("decode SingleResult: %v", err)
	}
	if result.StatusCode != http.StatusOK || result.ResultCount != 1 {
		t.Fatalf("unexpected SingleResult: %+v", result)
	}

	// Upstream Gateway 502 surfaces as 502 with error payload.
	failReq := httptest.NewRequest(http.MethodPost, "/api/workload/search", bytes.NewBufferString(`{"query":"fail"}`))
	failRec := httptest.NewRecorder()
	mux.ServeHTTP(failRec, failReq)
	if failRec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 when Gateway fails, got %d", failRec.Code)
	}
}

// NEW: Verify starting, polling, rejecting overlapping starts, and stopping a workload job.
func TestWorkloadStartStatusAndStop(t *testing.T) {
	var hits atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer gw.Close()

	query, _ := dapi.NewQueryService(&fakeReader{})
	index, _ := dapi.NewIndexService(&fakeFinder{})

	handler, err := NewHandler(query, index, WithGatewayURL(gw.URL), WithWorkloadClient(gw.Client()))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer handler.Close()

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	startBody := `{"mode":"sustained","queries":["keyboard","mouse"],"concurrency":2,"interval_ms":5,"sustained":true}`
	startReq := httptest.NewRequest(http.MethodPost, "/api/workload/start", bytes.NewBufferString(startBody))
	startRec := httptest.NewRecorder()
	mux.ServeHTTP(startRec, startReq)
	if startRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", startRec.Code, startRec.Body.String())
	}

	// Overlapping start returns 409 Conflict.
	dupReq := httptest.NewRequest(http.MethodPost, "/api/workload/start", bytes.NewBufferString(`{"query":"keyboard","total_requests":2,"concurrency":1}`))
	dupRec := httptest.NewRecorder()
	mux.ServeHTTP(dupRec, dupReq)
	if dupRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict while job active, got %d", dupRec.Code)
	}

	deadline := time.Now().Add(time.Second)
	for hits.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	statusReq := httptest.NewRequest(http.MethodGet, "/api/workload/status", nil)
	statusRec := httptest.NewRecorder()
	mux.ServeHTTP(statusRec, statusReq)
	if statusRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on status, got %d", statusRec.Code)
	}
	var snap loadgen.Snapshot
	if err := json.NewDecoder(statusRec.Body).Decode(&snap); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !snap.Active || snap.Sent < 3 {
		t.Fatalf("unexpected live workload snapshot: %+v", snap)
	}

	stopReq := httptest.NewRequest(http.MethodPost, "/api/workload/stop", nil)
	stopRec := httptest.NewRecorder()
	mux.ServeHTTP(stopRec, stopReq)
	if stopRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on stop, got %d", stopRec.Code)
	}
	var stopped loadgen.Snapshot
	if err := json.NewDecoder(stopRec.Body).Decode(&stopped); err != nil {
		t.Fatalf("decode stopped snapshot: %v", err)
	}
	if stopped.Active {
		t.Fatalf("expected stopped snapshot to be inactive: %+v", stopped)
	}
}

// NEW: Verify the embedded dashboard contains all interactive visualizer sections.
func TestServeUIContainsInteractiveVisualizerSections(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	body := rec.Body.String()
	for _, needle := range []string{
		"Workload Generator",
		"Trace Explorer",
		"Distributed Trace Visualization",
		"Dapper System Overview",
		"/api/workload/search",
		"/api/workload/start",
		"/api/workload/stop",
		"/api/config",
	} {
		if !strings.Contains(body, needle) {
			t.Errorf("expected HTML dashboard to contain %q", needle)
		}
	}
}
