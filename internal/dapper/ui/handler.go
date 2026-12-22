// basically exposes 2 dapi operations over http:
// 1: GET /api/traces based on traceID
// 2: GET traces based on a starttime, endtime and a limit
package ui

import (
	_ "embed" //enables embedding the html template
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/dexisback/dappper/internal/app/loadgen" // NEW: Reuse shared workload generator for dashboard traffic controls.
	"github.com/dexisback/dappper/internal/dapper/dapi"
)

// NEW: Restore go:embed directive so the trace viewer template is compiled into tracesHTML.
//
//go:embed templates/traces.html
var tracesHTML []byte //we're embedding the dashboard into the compiler binary

// NEW: Capability describes an implemented or unimplemented Dapper paper mechanism.
type Capability struct {
	Name        string `json:"name"`
	Implemented bool   `json:"implemented"`
	Details     string `json:"details"`
}

// NEW: SystemConfig exposes live local configuration and capability metadata to the UI.
type SystemConfig struct {
	QueryAddr            string       `json:"query_addr"`
	GatewayURL           string       `json:"gateway_url"`
	CollectorURL         string       `json:"collector_url"`
	SearchURL            string       `json:"search_url"`
	CacheURL             string       `json:"cache_url"`
	CatalogURL           string       `json:"catalog_url"`
	InventoryURL         string       `json:"inventory_url"`
	TraceDir             string       `json:"trace_dir"`
	DatabasePath         string       `json:"database_path"`
	RuntimeSampleRate    float64      `json:"runtime_sample_rate"`
	CollectionSampleRate float64      `json:"collection_sample_rate"`
	Capabilities         []Capability `json:"capabilities,omitempty"`
}

// NEW: Option configures optional dashboard workload and system metadata settings.
type Option func(*Handler) error

// NEW: WithGatewayURL sets the local Gateway base URL used by dashboard workload controls.
func WithGatewayURL(rawURL string) Option {
	return func(h *Handler) error {
		if err := validateLocalURL(rawURL); err != nil {
			return err
		}
		h.gatewayURL = strings.TrimRight(strings.TrimSpace(rawURL), "/")
		return nil
	}
}

// NEW: WithWorkloadClient overrides the HTTP client used by the workload runner (primarily for tests).
func WithWorkloadClient(client *http.Client) Option {
	return func(h *Handler) error {
		h.workloadClient = client
		return nil
	}
}

// NEW: WithSystemConfig supplies runtime configuration metadata surfaced via GET /api/config.
func WithSystemConfig(cfg SystemConfig) Option {
	return func(h *Handler) error {
		h.sysConfig = cfg
		return nil
	}
}

// handler connects http requests to the dapi services:
type Handler struct {
	query *dapi.QueryService
	index *dapi.IndexService

	// NEW: Controlled workload runner and system config for interactive dashboard endpoints.
	gatewayURL     string
	workloadClient *http.Client
	runner         *loadgen.Runner
	sysConfig      SystemConfig
}

// CHANGED: Accept optional functional options without breaking existing two-argument callers.
func NewHandler(query *dapi.QueryService, index *dapi.IndexService, opts ...Option) (*Handler, error) {
	if query == nil {
		return nil, errors.New("query service cannot be nil")
	}

	if index == nil {
		return nil, errors.New("index service cannot be nil")
	}

	h := &Handler{
		query:      query,
		index:      index,
		gatewayURL: "http://localhost:8080",
		sysConfig: SystemConfig{
			QueryAddr:            "127.0.0.1:8086",
			GatewayURL:           "http://localhost:8080",
			CollectorURL:         "http://localhost:8081",
			SearchURL:            "http://localhost:8082",
			CacheURL:             "http://localhost:8083",
			CatalogURL:           "http://localhost:8084",
			InventoryURL:         "http://localhost:8085",
			TraceDir:             "data/traces",
			DatabasePath:         "data/traces/dapper.db",
			RuntimeSampleRate:    1.0,
			CollectionSampleRate: 1.0,
		},
	}

	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(h); err != nil {
			return nil, err
		}
	}

	if h.sysConfig.GatewayURL == "" {
		h.sysConfig.GatewayURL = h.gatewayURL
	}
	if len(h.sysConfig.Capabilities) == 0 {
		h.sysConfig.Capabilities = defaultCapabilities()
	}

	runner, err := loadgen.NewRunner(h.gatewayURL, h.workloadClient)
	if err != nil {
		return nil, fmt.Errorf("initialize workload runner: %w", err)
	}
	h.runner = runner

	return h, nil
}

// NEW: Close stops any active background workload cleanly during shutdown.
func (h *Handler) Close() {
	if h.runner != nil {
		h.runner.Stop()
	}
}

// attach the api endpoints to a ServeMux:
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /", h.handleUI)
	mux.HandleFunc("GET /api/traces", h.handleFindTraces)
	mux.HandleFunc("GET /api/traces/{traceID}", h.handleGetTrace)

	// NEW: Dashboard configuration and workload generator endpoints.
	mux.HandleFunc("GET /api/config", h.handleGetConfig)
	mux.HandleFunc("POST /api/workload/search", h.handleWorkloadSearch)
	mux.HandleFunc("POST /api/workload/start", h.handleWorkloadStart)
	mux.HandleFunc("POST /api/workload/stop", h.handleWorkloadStop)
	mux.HandleFunc("GET /api/workload/status", h.handleWorkloadStatus)
}

func (h *Handler) handleGetTrace(w http.ResponseWriter, r *http.Request) {
	traceID, err := strconv.ParseUint(r.PathValue("traceID"), 10, 64)
	if err != nil {
		http.Error(w, "invalid trace ID", http.StatusBadRequest)
		return
	}

	result, err := h.query.GetTrace(r.Context(), traceID)
	if err != nil {
		http.Error(w, "failed to retrieve trace", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) handleFindTraces(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()

	start, err := time.Parse(time.RFC3339Nano, params.Get("start"))
	if err != nil {
		http.Error(w, "invalid or missing start timestamp", http.StatusBadRequest)
		return
	}

	end, err := time.Parse(time.RFC3339Nano, params.Get("end"))
	if err != nil {
		http.Error(w, "invalid or missing end timestamp", http.StatusBadRequest)
		return
	}

	limit := 100 // Default listing limit.
	if rawLimit := params.Get("limit"); rawLimit != "" {
		limit, err = strconv.Atoi(rawLimit)
		if err != nil || limit <= 0 {
			http.Error(w, "limit must be a positive integer", http.StatusBadRequest)
			return
		}
	}

	result, err := h.index.FindTraces(r.Context(), start, end, limit)
	if err != nil {
		http.Error(w, "failed to discover traces", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, result)
}

// NEW: handleGetConfig returns local addresses, sampling rates, and implemented capabilities.
func (h *Handler) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.sysConfig)
}

// NEW: handleWorkloadSearch executes one search request against the configured Gateway.
func (h *Handler) handleWorkloadSearch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query string `json:"query"`
	}

	if err := decodeJSONBody(w, r, &body); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	if strings.TrimSpace(body.Query) == "" {
		writeJSONError(w, http.StatusBadRequest, "search query cannot be empty")
		return
	}

	result, err := h.runner.ExecuteOnce(r.Context(), body.Query, 5*time.Second)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, result)
		return
	}

	writeJSON(w, http.StatusOK, result)
}

// NEW: handleWorkloadStart launches a non-blocking bounded or sustained workload job against Gateway.
func (h *Handler) handleWorkloadStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mode          string   `json:"mode"`
		Query         string   `json:"query"`
		Queries       []string `json:"queries"`
		TotalRequests int      `json:"total_requests"`
		Concurrency   int      `json:"concurrency"`
		IntervalMs    int64    `json:"interval_ms"`
		Sustained     bool     `json:"sustained"`
	}

	if err := decodeJSONBody(w, r, &body); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	queries := body.Queries
	if len(queries) == 0 && strings.TrimSpace(body.Query) != "" {
		queries = []string{body.Query}
	}

	snapshot, err := h.runner.Start(loadgen.JobConfig{
		Mode:          body.Mode,
		Queries:       queries,
		TotalRequests: body.TotalRequests,
		Concurrency:   body.Concurrency,
		Interval:      time.Duration(body.IntervalMs) * time.Millisecond,
		Timeout:       5 * time.Second,
		Sustained:     body.Sustained,
	})
	if err != nil {
		if strings.Contains(err.Error(), "already running") {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	writeJSON(w, http.StatusAccepted, snapshot)
}

// NEW: handleWorkloadStop cancels an active workload job and returns final statistics.
func (h *Handler) handleWorkloadStop(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.runner.Stop())
}

// NEW: handleWorkloadStatus returns live statistics for the active or most recent workload job.
func (h *Handler) handleWorkloadStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.runner.Status())
}

// serialise API responses:
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		// The response may already have been partially written.
		return
	}
}

// NEW: writeJSONError formats error payloads consistently for frontend consumption.
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// NEW: decodeJSONBody reads a single JSON object bounded to 1 MiB.
func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	defer r.Body.Close()

	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("invalid request JSON: %w", err)
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}

	return nil
}

// NEW: validateLocalURL ensures the dashboard only sends controlled workload traffic to loopback addresses.
func validateLocalURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return errors.New("gateway URL cannot be empty")
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid gateway URL: %w", err)
	}

	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("gateway URL scheme must be http or https")
	}

	host := parsed.Hostname()
	if strings.EqualFold(host, "localhost") {
		return nil
	}

	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}

	return fmt.Errorf("gateway URL host %q must be a loopback address", host)
}

// NEW: defaultCapabilities reflects only features implemented or explicitly absent in this repository.
func defaultCapabilities() []Capability {
	return []Capability{
		{Name: "Trace & span creation", Implemented: true, Details: "Gateway starts root spans (StartRootSpan); child RPC spans use StartSpan and EndSpan."},
		{Name: "Context propagation", Implemented: true, Details: "Propagated via X-Dapper-TraceID, X-Dapper-SpanID, and X-Dapper-Sampled HTTP headers."},
		{Name: "Runtime sampling", Implemented: true, Details: "Fixed-probability head sampling at Gateway via TRACE_SAMPLE_RATE."},
		{Name: "Asynchronous local recording", Implemented: true, Details: "Each process queues sampled spans through recording.Writer to data/traces/*.jsonl (blocks if channel fills)."},
		{Name: "Daemon log collection", Implemented: true, Details: "cmd/dapperd polls JSONL logs with backoff, batch delivery keys, and rotation/truncation recovery."},
		{Name: "Collection sampling", Implemented: true, Details: "collector.HashSampler applies FNV-1a on 8-byte TraceID for consistent cross-batch trace decisions."},
		{Name: "SQLite persistence", Implemented: true, Details: "depot.SQLiteDepot merges partial client/server span records on (trace_id, span_id) and indexes UTC times."},
		{Name: "Trace querying & tree reconstruction", Implemented: true, Details: "dapi exposes GetTrace and time-range FindTraces; flat spans reassemble via ParentID."},
		{Name: "RPC annotations", Implemented: true, Details: "Client Send/Recv and Server Recv/Send timestamps plus key-value Fields (method, url, path, status_code)."},
		{Name: "Adaptive sampling", Implemented: false, Details: "Sampling uses static configured probabilities rather than dynamic QPS throttling."},
		{Name: "Drop-on-full local buffer", Implemented: false, Details: "recording.Writer blocks when its channel is full instead of shedding spans under overload."},
		{Name: "Annotation / service index search & clock-skew correction", Implemented: false, Details: "Queries filter by trace ID or time range only, without annotation search or cross-host clock skew adjustment."},
	}
}

func (h *Handler) handleUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	_, _ = w.Write(tracesHTML)
}
