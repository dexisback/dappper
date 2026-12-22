package collector

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

//this exposes the existing collector through HTTP

type HTTPHandler struct {
	collector *Collector
}

// create an http handler around an existing collector:
func NewHTTPHandler(collector *Collector) (*HTTPHandler, error) {
	if collector == nil {
		return nil, errors.New("collector cannot be nil")
	}

	return &HTTPHandler{
		collector: collector,
	}, nil
}

// register the collector endpoint:
func (h *HTTPHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /collect", h.handleCollect)
}

// recieve and process a batch of recorded spans:
func (h *HTTPHandler) handleCollect(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 10<<20)
	defer r.Body.Close()

	var records []recording.SpanRecord

	decoder := json.NewDecoder(r.Body)

	if err := decoder.Decode(&records); err != nil {
		http.Error(w, "invalid span records: "+err.Error(), http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		http.Error(w, "request must contain exactly one JSON value", http.StatusBadRequest)
		return
	}

	if err := h.collector.Collect(r.Context(), records); err != nil {
		http.Error(w, "collection failed", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
