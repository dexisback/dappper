//catalog HTTP service and Levenshtein fuzzy search.

// exposes: GET /products/search?q=mechanicl keyboard

// read the search query -> compare it against catalog using levenshtein ->< rank matches by ascending edit distance -> returns the matching products as JSON
package catalog

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/dexisback/dappper/internal/app/model"
	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

const maxEditDistance = 5 //maximum edit distance for levenshtein

type Server struct {
	onSpan func(*trace.Span)
}

func NewServer(onSpan func(*trace.Span)) *Server {
	return &Server{
		onSpan: onSpan,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /products/search", s.handleSearch)

	middleware := &instrumentation.TracingMiddleware{
		OnSpan: s.onSpan,
	}

	return middleware.Middleware(mux)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))

	if query == "" {
		http.Error(w, "query parameter q is required", http.StatusBadRequest)
		return
	}

	type result struct {
		product  model.Product
		distance int
	}

	results := make([]result, 0)

	normalizedQuery := strings.ToLower(query)

	for _, product := range products {
		// CHANGED: Score against both full product name and individual tokens so single-word queries match multi-word products.
		distance := productDistance(
			normalizedQuery,
			strings.ToLower(product.Name),
		)

		if distance <= maxEditDistance {
			results = append(results, result{
				product:  product,
				distance: distance,
			})
		}
	}

	// NEW: Rank closest matches first.
	sort.Slice(results, func(i, j int) bool {
		if results[i].distance == results[j].distance {
			return results[i].product.ID < results[j].product.ID
		}

		return results[i].distance < results[j].distance
	})

	matches := make([]model.Product, 0, len(results))

	for _, result := range results {
		matches = append(matches, result.product)
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(matches); err != nil {
		return
	}
}

func levenshtein(a, b string) int {
	previous := make([]int, len(b)+1)
	current := make([]int, len(b)+1)

	for j := range previous {
		previous[j] = j
	}

	for i := 1; i <= len(a); i++ {
		current[0] = i

		for j := 1; j <= len(b); j++ {
			cost := 0

			if a[i-1] != b[j-1] {
				cost = 1
			}

			deletion := previous[j] + 1
			insertion := current[j-1] + 1
			substitution := previous[j-1] + cost

			current[j] = min(deletion, insertion, substitution)
		}

		previous, current = current, previous
	}

	return previous[len(b)]
}

// NEW: Return the closest Levenshtein distance across the full name and its tokens.
func productDistance(query, name string) int {
	best := levenshtein(query, name)
	for _, token := range strings.Fields(name) {
		if d := levenshtein(query, token); d < best {
			best = d
		}
	}
	return best
}

// CHANGED: Compares the query against both the full product name and whitespace-delimited tokens.
