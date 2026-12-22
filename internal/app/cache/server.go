package cache

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

//simple inmemory http service. search calls it to :
// GET cache/{key}
// PUT cache/{key}

type Server struct {
	mu     sync.RWMutex
	items  map[string][]byte
	onSpan func(*trace.Span)
}

func NewServer(onSpan func(*trace.Span)) *Server {
	return &Server{
		items:  make(map[string][]byte),
		onSpan: onSpan,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /cache/{key}", s.handleGet)
	mux.HandleFunc("PUT /cache/{key}", s.handlePut)

	return (&instrumentation.TracingMiddleware{
		OnSpan: s.onSpan,
	}).Middleware(mux)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	s.mu.RLock()
	value, exists := s.items[key]
	s.mu.RUnlock()

	if !exists {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(value)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	defer r.Body.Close()

	var value json.RawMessage

	if err := json.NewDecoder(r.Body).Decode(&value); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	if !json.Valid(value) {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	//copy the bytes so the cache owns its stored value
	stored := append([]byte(nil), value...)

	s.mu.Lock()
	s.items[key] = stored
	s.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}
