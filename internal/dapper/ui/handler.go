// basically exposes 2 dapi operations over http:
// 1: GET /api/traces based on traceID
// 2: GET traces based on a starttime, endtime and a limit
package ui

import (
	_ "embed" //enables embedding the html template
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/dexisback/dappper/internal/dapper/dapi"
)

// NEW: Restore go:embed directive so the trace viewer template is compiled into tracesHTML.
//
//go:embed templates/traces.html
var tracesHTML []byte //we're embedding the dashboard into the compiler binary

// handler connects http requests to the dapi services:
type Handler struct {
	query *dapi.QueryService
	index *dapi.IndexService
}

func NewHandler(query *dapi.QueryService, index *dapi.IndexService) (*Handler, error) {
	if query == nil {
		return nil, errors.New("query service cannot be nil")
	}

	if index == nil {
		return nil, errors.New("index service cannot be nil")
	}

	return &Handler{
		query: query,
		index: index,
	}, nil
}

// attach the api endpoints to a ServeMux:
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /", h.handleUI)
	mux.HandleFunc("GET /api/traces", h.handleFindTraces)
	mux.HandleFunc("GET /api/traces/{traceID}", h.handleGetTrace)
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

	limit := 100 // NEW: Default listing limit.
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

// serialise API responses:
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		// The response may already have been partially written.
		return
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
