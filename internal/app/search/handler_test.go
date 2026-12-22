package search

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dexisback/dappper/internal/app/model"
	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func newTestServer(t *testing.T, products []model.Product, inventory map[string]int) (*Server, *atomic.Int32) {
	t.Helper()

	var catalogCalls atomic.Int32

	var cacheMu sync.RWMutex
	cache := make(map[string][]byte)

	cacheMux := http.NewServeMux()

	cacheMux.HandleFunc("GET /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		cacheMu.RLock()
		value, exists := cache[r.PathValue("key")]
		cacheMu.RUnlock()

		if !exists {
			http.NotFound(w, r)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(value)
	})

	cacheMux.HandleFunc("PUT /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		var value json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&value); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		cacheMu.Lock()
		cache[r.PathValue("key")] = append([]byte(nil), value...)
		cacheMu.Unlock()

		w.WriteHeader(http.StatusNoContent)
	})

	cacheServer := httptest.NewServer(cacheMux)
	t.Cleanup(cacheServer.Close)

	catalogMux := http.NewServeMux()
	catalogMux.HandleFunc("GET /products/search", func(w http.ResponseWriter, r *http.Request) {
		catalogCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(products)
	})

	catalogServer := httptest.NewServer(catalogMux)
	t.Cleanup(catalogServer.Close)

	inventoryMux := http.NewServeMux()
	inventoryMux.HandleFunc("GET /inventory/{productID}", func(w http.ResponseWriter, r *http.Request) {
		productID := r.PathValue("productID")

		quantity, exists := inventory[productID]
		if !exists {
			http.Error(w, "inventory unavailable", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"product_id": productID,
			"quantity":   quantity,
		})
	})

	inventoryServer := httptest.NewServer(inventoryMux)
	t.Cleanup(inventoryServer.Close)

	server := &Server{
		client:       &http.Client{},
		cacheURL:     cacheServer.URL,
		catalogURL:   catalogServer.URL,
		inventoryURL: inventoryServer.URL,
	}

	return server, &catalogCalls
}

func TestSearchCacheMiss(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
		{ID: "P002", Name: "Wireless Mouse"},
	}

	server, catalogCalls := newTestServer(t, products, map[string]int{
		"P001": 24,
		"P002": 51,
	})

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", rec.Code, rec.Body.String())
	}

	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", got)
	}

	var results []SearchResult
	if err := json.NewDecoder(rec.Body).Decode(&results); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	if results[0].ID != "P001" || results[0].Name != "Mechanical Keyboard" {
		t.Errorf("unexpected first product: %+v", results[0].Product)
	}

	if results[0].Quantity == nil || *results[0].Quantity != 24 {
		t.Errorf("expected P001 quantity 24, got %+v", results[0].Quantity)
	}

	if results[1].Quantity == nil || *results[1].Quantity != 51 {
		t.Errorf("expected P002 quantity 51, got %+v", results[1].Quantity)
	}

	if catalogCalls.Load() != 1 {
		t.Errorf("expected 1 catalog call, got %d", catalogCalls.Load())
	}
}

func TestSearchCacheHit(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
	}

	server, catalogCalls := newTestServer(t, products, map[string]int{
		"P001": 24,
	})

	firstReq := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	firstRec := httptest.NewRecorder()
	server.handleSearch(firstRec, firstReq)

	if firstRec.Code != http.StatusOK {
		t.Fatalf("first request: expected status 200, got %d", firstRec.Code)
	}

	secondReq := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	secondRec := httptest.NewRecorder()
	server.handleSearch(secondRec, secondReq)

	if secondRec.Code != http.StatusOK {
		t.Fatalf("second request: expected status 200, got %d", secondRec.Code)
	}

	if got := secondRec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("second request: expected Content-Type application/json, got %q", got)
	}

	if catalogCalls.Load() != 1 {
		t.Errorf("expected catalog to be called once, got %d", catalogCalls.Load())
	}

	var cachedResults []SearchResult
	if err := json.NewDecoder(secondRec.Body).Decode(&cachedResults); err != nil {
		t.Fatalf("failed to decode cached response: %v", err)
	}
	if len(cachedResults) != 1 || cachedResults[0].Name != "Mechanical Keyboard" || cachedResults[0].Quantity == nil || *cachedResults[0].Quantity != 24 {
		t.Fatalf("unexpected cached response: %+v", cachedResults)
	}
}

func TestSearchPartialInventoryFailure(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
		{ID: "P002", Name: "Wireless Mouse"},
	}

	server, _ := newTestServer(t, products, map[string]int{
		"P001": 24,
	})

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	rawBody := rec.Body.String()
	if !strings.Contains(rawBody, `"quantity":null`) {
		t.Errorf("expected partial failure to serialize quantity as null, got %s", rawBody)
	}

	var results []SearchResult
	if err := json.NewDecoder(strings.NewReader(rawBody)).Decode(&results); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	if results[0].Quantity == nil || *results[0].Quantity != 24 {
		t.Errorf("expected P001 quantity 24")
	}

	if results[1].Quantity != nil {
		t.Errorf("expected P002 quantity to be nil, got %d", *results[1].Quantity)
	}
}

func TestSearchMissingQuery(t *testing.T) {
	server := &Server{}

	for _, target := range []string{"/search", "/search?q=%20%20"} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()

		server.handleSearch(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: expected status 400, got %d", target, rec.Code)
		}
	}
}

func TestSearchCacheWriteFailure(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
	}

	cacheMux := http.NewServeMux()
	cacheMux.HandleFunc("GET /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	cacheMux.HandleFunc("PUT /cache/{key}", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "cache unavailable", http.StatusInternalServerError)
	})

	cacheServer := httptest.NewServer(cacheMux)
	defer cacheServer.Close()

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(products)
	}))
	defer catalogServer.Close()

	inventoryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"product_id":"P001","quantity":24}`)
	}))
	defer inventoryServer.Close()

	server := &Server{
		client:       &http.Client{},
		cacheURL:     cacheServer.URL,
		catalogURL:   catalogServer.URL,
		inventoryURL: inventoryServer.URL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200 despite cache write failure, got %d", rec.Code)
	}
}

func TestSearchCacheOutageFallsThroughToCatalog(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
	}

	closedCache := httptest.NewServer(http.NotFoundHandler())
	closedCacheURL := closedCache.URL
	closedCache.Close()

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(products)
	}))
	defer catalogServer.Close()

	inventoryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"product_id":"P001","quantity":12}`)
	}))
	defer inventoryServer.Close()

	server := &Server{
		client:       &http.Client{},
		cacheURL:     closedCacheURL,
		catalogURL:   catalogServer.URL,
		inventoryURL: inventoryServer.URL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()
	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200 despite cache outage, got %d", rec.Code)
	}
}

func TestSearchCatalogFailureReturnsBadGateway(t *testing.T) {
	cacheServer := httptest.NewServer(http.NotFoundHandler())
	defer cacheServer.Close()

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "catalog error", http.StatusInternalServerError)
	}))
	defer catalogServer.Close()

	server := &Server{
		client:     &http.Client{},
		cacheURL:   cacheServer.URL,
		catalogURL: catalogServer.URL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()
	server.handleSearch(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected status 502, got %d", rec.Code)
	}
}

func TestNewHandlerInstrumentsSearchRequests(t *testing.T) {
	products := []model.Product{
		{ID: "P001", Name: "Mechanical Keyboard"},
	}

	srvHelper, _ := newTestServer(t, products, map[string]int{"P001": 7})
	t.Setenv("CACHE_URL", srvHelper.cacheURL)
	t.Setenv("CATALOG_URL", srvHelper.catalogURL)
	t.Setenv("INVENTORY_URL", srvHelper.inventoryURL)

	sampler, err := dapperruntime.NewSampler(1)
	if err != nil {
		t.Fatalf("create sampler: %v", err)
	}
	tracer, err := dapperruntime.NewTracer(sampler)
	if err != nil {
		t.Fatalf("create tracer: %v", err)
	}

	var spansMu sync.Mutex
	var spans []*trace.Span
	handler := NewHandler(tracer, func(span *trace.Span) {
		spansMu.Lock()
		spans = append(spans, span)
		spansMu.Unlock()
	})

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	instrumentation.Inject(trace.Context{
		TraceID: 1234,
		SpanID:  5678,
		Sampled: true,
	}, req)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", rec.Code, rec.Body.String())
	}

	spansMu.Lock()
	defer spansMu.Unlock()
	// At least: Cache GET, Catalog GET, Inventory GET, Cache PUT, plus Search server span.
	if len(spans) < 4 {
		t.Fatalf("expected client and server spans to be recorded, got %d", len(spans))
	}
	for _, span := range spans {
		if span.TraceID != 1234 {
			t.Errorf("expected propagated trace ID 1234, got %d", span.TraceID)
		}
	}
}
