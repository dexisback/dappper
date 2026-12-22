//testing a complete http request through both instrumentation layers:

// clietn creates an rpc span -> client injects trace context into headers -> server extracts that context -> server records its events against the same span ID -> both sides emit their partial span records
package instrumentation

import (
	"context" // NEW: Build client requests with context.
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time" // NEW: Bound waiting for server span callback.

	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func TestTraceContextPropagation(t *testing.T) {
	expected := trace.Context{
		TraceID: 12345,
		SpanID:  67890,
		Sampled: true,
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)

	Inject(expected, req)

	actual, err := Extract(req)
	if err != nil {
		t.Fatalf("Extract() error = %v", err)
	}

	if actual != expected {
		t.Fatalf("Extract() = %+v, want %+v", actual, expected)
	}
}

func TestClientServerTracing(t *testing.T) {
	sampler, err := dapperruntime.NewSampler(1)
	if err != nil {
		t.Fatalf("create sampler: %v", err)
	}

	tracer, err := dapperruntime.NewTracer(sampler)
	if err != nil {
		t.Fatalf("create tracer: %v", err)
	}

	var clientSpan *trace.Span
	// CHANGED: Receive serverSpan over a buffered channel to avoid a data race with client.Do returning.
	serverSpanCh := make(chan *trace.Span, 1)

	// The server records its partial RPC span.
	middleware := &TracingMiddleware{
		OnSpan: func(span *trace.Span) {
			serverSpanCh <- span
		},
	}

	handler := middleware.Middleware(http.HandlerFunc(
		func(w http.ResponseWriter, req *http.Request) {
			// Verify that the server can access the propagated context.
			ctx, ok := TraceContextFromContext(req.Context())
			if !ok {
				t.Error("server request has no trace context")
			}

			if ctx.TraceID == 0 || ctx.SpanID == 0 {
				t.Error("server received invalid trace context")
			}

			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok")
		},
	))

	server := httptest.NewServer(handler)
	defer server.Close()

	// The client records its partial RPC span.
	transport := NewTracingTransport(
		http.DefaultTransport,
		tracer,
		func(span *trace.Span) {
			clientSpan = span
		},
	)

	client := &http.Client{
		Transport: transport,
	}

	parent := trace.Context{
		TraceID: 111,
		SpanID:  222,
		Sampled: true,
	}

	// CHANGED: Use http.NewRequestWithContext instead of httptest.NewRequest so RequestURI is not set for client.Do.
	reqCtx := WithTraceContext(context.Background(), parent)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext() error = %v", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do() error = %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	if clientSpan == nil {
		t.Fatal("client span was not recorded")
	}

	var serverSpan *trace.Span
	select {
	case serverSpan = <-serverSpanCh:
	case <-time.After(time.Second):
		t.Fatal("server span was not recorded")
	}

	// Both processes must refer to the same logical RPC span.
	if clientSpan.TraceID != serverSpan.TraceID {
		t.Errorf("trace IDs differ: client=%d server=%d",
			clientSpan.TraceID, serverSpan.TraceID)
	}

	if clientSpan.SpanID != serverSpan.SpanID {
		t.Errorf("span IDs differ: client=%d server=%d",
			clientSpan.SpanID, serverSpan.SpanID)
	}

	if clientSpan.ParentID == nil {
		t.Error("client span has no parent ID")
	}

	if len(clientSpan.Annotations) != 2 {
		t.Errorf("client annotations = %d, want 2",
			len(clientSpan.Annotations))
	}

	if len(serverSpan.Annotations) != 2 {
		t.Errorf("server annotations = %d, want 2",
			len(serverSpan.Annotations))
	}
}

func TestUntracedRequest(t *testing.T) {
	called := false

	middleware := &TracingMiddleware{
		OnSpan: func(*trace.Span) {
			t.Error("unexpected span recorded for untraced request")
		},
	}

	handler := middleware.Middleware(http.HandlerFunc(
		func(w http.ResponseWriter, req *http.Request) {
			called = true
			w.WriteHeader(http.StatusOK)
		},
	))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, req)

	if !called {
		t.Error("handler was not called")
	}

	if recorder.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
}
