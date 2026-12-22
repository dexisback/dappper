//6. orchestrates cache, catalog and inventory calls, including parallel RPCs.
// the search service orchestrates the other 3 services:
// this checks cache -> on a miss, fetch from catalog -> fetch inventory for each product concurrently -> aggregate the results and write them back to cache -> return the response

package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dexisback/dappper/internal/app/model"
	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

// SearchResult pairs a catalog product with its optional inventory count.
type SearchResult struct {
	model.Product
	Quantity *int `json:"quantity"`
}

type Server struct {
	client       *http.Client
	cacheURL     string
	catalogURL   string
	inventoryURL string
	onSpan       func(*trace.Span)
}

func NewHandler(tracer *dapperruntime.Tracer, spanCallbacks ...func(*trace.Span)) http.Handler {
	var onSpan func(*trace.Span)
	if len(spanCallbacks) > 0 {
		onSpan = spanCallbacks[0]
	}

	transport := http.DefaultTransport
	if tracer != nil {
		transport = instrumentation.NewTracingTransport(http.DefaultTransport, tracer, onSpan)
	}

	// Service URLs can be overridden through environment variables.
	server := &Server{
		client: &http.Client{
			Timeout:   3 * time.Second,
			Transport: transport,
		},
		cacheURL:     envOrDefault("CACHE_URL", "http://localhost:8083"),
		catalogURL:   envOrDefault("CATALOG_URL", "http://localhost:8084"),
		inventoryURL: envOrDefault("INVENTORY_URL", "http://localhost:8085"),
		onSpan:       onSpan,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /search", server.handleSearch)

	// Instrument incoming requests to the Search service.
	return (&instrumentation.TracingMiddleware{
		OnSpan: onSpan,
	}).Middleware(mux)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" {
		http.Error(w, "missing search query", http.StatusBadRequest)
		return
	}

	// Try the cache first; a cache miss or outage falls through to the catalog.
	cacheKey := url.PathEscape(query)
	cacheRequest, err := http.NewRequestWithContext(
		r.Context(),
		http.MethodGet,
		s.cacheURL+"/cache/"+cacheKey,
		nil,
	)
	if err == nil {
		cacheResponse, requestErr := s.client.Do(cacheRequest)
		if requestErr == nil {
			cachedBody, readErr := io.ReadAll(cacheResponse.Body)
			cacheResponse.Body.Close()

			if cacheResponse.StatusCode == http.StatusOK && readErr == nil && json.Valid(cachedBody) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(cachedBody)
				return
			}
		}
	}

	// Cache miss. Fetch matching products from Catalog.
	catalogRequest, err := http.NewRequestWithContext(
		r.Context(),
		http.MethodGet,
		s.catalogURL+"/products/search?q="+url.QueryEscape(query),
		nil,
	)
	if err != nil {
		http.Error(w, "could not create catalog request", http.StatusInternalServerError)
		return
	}

	catalogResponse, err := s.client.Do(catalogRequest)
	if err != nil {
		http.Error(w, "catalog service unavailable", http.StatusBadGateway)
		return
	}
	defer catalogResponse.Body.Close()

	if catalogResponse.StatusCode != http.StatusOK {
		http.Error(w, "catalog service returned an error", http.StatusBadGateway)
		return
	}

	var products []model.Product
	if err := json.NewDecoder(catalogResponse.Body).Decode(&products); err != nil {
		http.Error(w, "invalid catalog response", http.StatusBadGateway)
		return
	}

	// Fetch inventory for all matching products concurrently.
	results := make([]SearchResult, len(products))

	var wg sync.WaitGroup

	for i, product := range products {
		wg.Add(1)

		go func(i int, product model.Product) {
			defer wg.Done()

			results[i] = SearchResult{
				Product: product,
			}

			quantity, err := s.fetchInventory(r.Context(), product.ID)
			if err != nil {
				// Inventory failure is partial, not fatal.
				return
			}

			results[i].Quantity = &quantity
		}(i, product)
	}

	wg.Wait()

	// cache the aggregated response. Cache write failures are
	// non-fatal because the search results are still available.
	if body, err := json.Marshal(results); err == nil {
		putRequest, requestErr := http.NewRequestWithContext(
			r.Context(),
			http.MethodPut,
			s.cacheURL+"/cache/"+cacheKey,
			jsonBody(body),
		)

		if requestErr == nil {
			putRequest.Header.Set("Content-Type", "application/json")
			if response, err := s.client.Do(putRequest); err == nil {
				response.Body.Close()
			}
		}
	}

	//return the aggregated search results
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(results); err != nil {
		// The response may already have been partially written.
		return
	}
}

func (s *Server) fetchInventory(ctx context.Context, productID string) (int, error) {
	requestURL := fmt.Sprintf(
		"%s/inventory/%s",
		s.inventoryURL,
		url.PathEscape(productID),
	)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return 0, err
	}

	response, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("inventory returned status %d", response.StatusCode)
	}

	var body struct {
		ProductID string `json:"product_id"`
		Quantity  int    `json:"quantity"`
	}

	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		return 0, err
	}

	return body.Quantity, nil
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func jsonBody(body []byte) *bytes.Reader {
	return bytes.NewReader(body)
}

//NOTE: Inventory failures won't fail the entire search; the product remains in the response with quantity: null. This gives us a way to demonstrate partial failures
