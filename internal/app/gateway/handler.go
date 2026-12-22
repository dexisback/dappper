// entry point for search requests.
package gateway

import (
	"io"
	"net/http"
	"net/url"
	"os"
	"strings" // NEW: Normalize whitespace-only queries.
	"time"

	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

// server represents the gateway service
type Server struct {
	client    *http.Client
	searchURL string
	tracer    *dapperruntime.Tracer // NEW: Starts root spans for untraced incoming requests.
	onSpan    func(*trace.Span)     // NEW: Submits completed root spans to the recorder.
}

func NewHandler(tracer *dapperruntime.Tracer, spanCallbacks ...func(*trace.Span)) http.Handler {
	var onSpan func(*trace.Span)
	if len(spanCallbacks) > 0 {
		onSpan = spanCallbacks[0]
	}

	// CHANGED: Guard nil tracer so untraced test usage cannot panic in TracingTransport.
	transport := http.DefaultTransport
	if tracer != nil {
		transport = instrumentation.NewTracingTransport(http.DefaultTransport, tracer, onSpan)
	}

	// create a client span for the search rpc
	server := &Server{
		client: &http.Client{
			Timeout:   5 * time.Second,
			Transport: transport,
		},
		searchURL: envOrDefault("SEARCH_URL", "http://localhost:8082"),
		tracer:    tracer, // NEW: Wire tracer onto Server for root span creation.
		onSpan:    onSpan, // NEW: Wire span callback onto Server for root span recording.
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /search", server.handleSearch)

	// now we instrument incoming requests at the gateway
	return (&instrumentation.TracingMiddleware{
		OnSpan: onSpan,
	}).Middleware(mux)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	// CHANGED: Trim whitespace so blank queries fail fast with 400.
	query := strings.TrimSpace(r.URL.Query().Get("q"))

	if query == "" {
		http.Error(w, "missing search query", http.StatusBadRequest)
		return
	}

	// NEW: Start a root span when an edge request arrives without incoming trace context.
	if _, hasTrace := instrumentation.TraceContextFromContext(r.Context()); !hasTrace && s.tracer != nil {
		rootSpan, rootCtx, err := s.tracer.StartRootSpan(r.Method + " " + r.URL.Path)
		if err != nil {
			http.Error(w, "could not start trace", http.StatusInternalServerError)
			return
		}

		r = r.WithContext(instrumentation.WithTraceContext(r.Context(), rootCtx))

		defer func() {
			if endErr := s.tracer.EndSpan(rootSpan); endErr == nil && rootCtx.Sampled && s.onSpan != nil {
				s.onSpan(rootSpan)
			}
		}()
	}

	// forward the request while preserving its incoming trace context
	target := s.searchURL + "/search?q=" + url.QueryEscape(query)

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		http.Error(w, "could not create search request", http.StatusInternalServerError)
		return
	}

	response, err := s.client.Do(req)
	if err != nil {
		http.Error(w, "search service unavailable", http.StatusBadGateway)
		return
	}
	defer response.Body.Close()

	if contentType := response.Header.Get("Content-Type"); contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}

	w.WriteHeader(response.StatusCode)

	if _, err := io.Copy(w, response.Body); err != nil {
		// The response may already have been partially written.
		return
	}
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
