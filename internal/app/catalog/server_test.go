package catalog

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url" // NEW: Escape test queries with spaces before building httptest URLs.
	"reflect"
	"testing"

	"github.com/dexisback/dappper/internal/app/model"
)

func TestCatalogSearch(t *testing.T) {
	tests := []struct {
		name           string
		query          string
		expectedStatus int
		expectedIDs    []string
	}{
		{
			name:           "exact match",
			query:          "mechanical keyboard",
			expectedStatus: http.StatusOK,
			expectedIDs:    []string{"P001"},
		},
		{
			name:           "typo",
			query:          "mechanicl keyboard",
			expectedStatus: http.StatusOK,
			expectedIDs:    []string{"P001"},
		},
		{
			name:           "case insensitive",
			query:          "MECHANICAL KEYBOARD",
			expectedStatus: http.StatusOK,
			expectedIDs:    []string{"P001"},
		},
		{
			name:           "empty query",
			query:          "",
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "unrelated query",
			query:          "zzzzzzzzzzzz",
			expectedStatus: http.StatusOK,
			expectedIDs:    []string{},
		},
	}

	server := NewServer(nil)
	handler := server.Handler()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodGet,
				// CHANGED: Escape query string so spaces do not break HTTP request-line parsing.
				"/products/search?q="+url.QueryEscape(tt.query),
				nil,
			)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)

			if recorder.Code != tt.expectedStatus {
				t.Fatalf(
					"expected status %d, got %d",
					tt.expectedStatus,
					recorder.Code,
				)
			}

			if tt.expectedStatus != http.StatusOK {
				return
			}

			var products []model.Product

			if err := json.NewDecoder(recorder.Body).Decode(&products); err != nil {
				t.Fatalf("decode response: %v", err)
			}

			actualIDs := make([]string, 0, len(products))
			for _, product := range products {
				actualIDs = append(actualIDs, product.ID)
			}

			if !reflect.DeepEqual(actualIDs, tt.expectedIDs) {
				t.Fatalf("expected IDs %v, got %v", tt.expectedIDs, actualIDs)
			}
		})
	}
}

func TestCatalogSearchOrdering(t *testing.T) {
	server := NewServer(nil)

	req := httptest.NewRequest(
		http.MethodGet,
		"/products/search?q=mouse",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}

	var products []model.Product

	if err := json.NewDecoder(recorder.Body).Decode(&products); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	// The exact "Wireless Mouse" match should rank first.
	if len(products) == 0 || products[0].ID != "P002" {
		t.Fatalf("expected P002 first, got %+v", products)
	}
}

func TestLevenshtein(t *testing.T) {
	tests := []struct {
		name     string
		a        string
		b        string
		expected int
	}{
		{"identical strings", "cat", "cat", 0},
		{"insertion", "cat", "cats", 1},
		{"deletion", "cats", "cat", 1},
		{"substitution", "cat", "cut", 1},
		{"multiple edits", "kitten", "sitting", 3},
		{"empty first string", "", "abc", 3},
		{"empty second string", "abc", "", 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := levenshtein(tt.a, tt.b)

			if got != tt.expected {
				t.Fatalf("expected distance %d, got %d", tt.expected, got)
			}
		})
	}
}
