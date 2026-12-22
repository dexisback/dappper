package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync" // NEW: Synchronize span capture in root tracing test.
	"testing"

	// NEW: Verify root span creation and header propagation through NewHandler.
	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func TestGatewaySearch(t *testing.T) {

	searchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("q") != "keyboard" {
			t.Errorf("expected query keyboard, got %q", r.URL.Query().Get("q"))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		_ = json.NewEncoder(w).Encode(map[string]string{
			"result": "Mechanical Keyboard",
		})
	}))
	defer searchServer.Close()

	server := &Server{
		client:    searchServer.Client(),
		searchURL: searchServer.URL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected application/json, got %q", got)
	}

	var body map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if body["result"] != "Mechanical Keyboard" {
		t.Errorf("unexpected response: %+v", body)
	}
}

func TestGatewayMissingQuery(t *testing.T) {
	server := &Server{}

	req := httptest.NewRequest(http.MethodGet, "/search", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
}

func TestGatewaySearchServiceUnavailable(t *testing.T) {

	searchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	searchURL := searchServer.URL
	searchServer.Close()

	server := &Server{
		client:    &http.Client{},
		searchURL: searchURL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected status 502, got %d", rec.Code)
	}
}

// NEW: Verify NewHandler starts a root span on untraced requests and propagates context to Search.
func TestNewHandlerCreatesRootSpanAndPropagatesTrace(t *testing.T) {
	var propagated trace.Context
	var extractErr error

	searchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		propagated, extractErr = instrumentation.Extract(r)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer searchServer.Close()

	t.Setenv("SEARCH_URL", searchServer.URL)

	sampler, err := dapperruntime.NewSampler(1)
	if err != nil {
		t.Fatalf("create sampler: %v", err)
	}
	tracer, err := dapperruntime.NewTracer(sampler)
	if err != nil {
		t.Fatalf("create tracer: %v", err)
	}

	var mu sync.Mutex
	var spans []*trace.Span
	handler := NewHandler(tracer, func(span *trace.Span) {
		mu.Lock()
		spans = append(spans, span)
		mu.Unlock()
	})

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	if extractErr != nil {
		t.Fatalf("expected trace headers propagated to search, got %v", extractErr)
	}
	if propagated.TraceID == 0 || propagated.SpanID == 0 || !propagated.Sampled {
		t.Fatalf("unexpected propagated trace context: %+v", propagated)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans (client RPC + root), got %d", len(spans))
	}

	var rootSpan, clientSpan *trace.Span
	for _, s := range spans {
		if s.ParentID == nil {
			rootSpan = s
		} else {
			clientSpan = s
		}
	}
	if rootSpan == nil || clientSpan == nil {
		t.Fatalf("expected both root and client spans, got %+v", spans)
	}
	if clientSpan.TraceID != rootSpan.TraceID || *clientSpan.ParentID != rootSpan.SpanID {
		t.Fatalf("unexpected parent-child relation: root=%+v client=%+v", rootSpan, clientSpan)
	}
	if clientSpan.SpanID != propagated.SpanID {
		t.Fatalf("expected propagated span ID %d, got %d", clientSpan.SpanID, propagated.SpanID)
	}
}
