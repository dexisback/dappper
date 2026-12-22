package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGatewaySearch(t *testing.T) {

	searchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("q") != "keyboard" {
			t.Errorf("expected query keyboard, got %q", r.URL.Query().Get("q"))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		_ = json.NewEncoder(w).Encode(map[string]string{
			"result": "Mechanical Keyboard",
		})
	}))
	defer searchServer.Close()

	server := &Server{
		client:    searchServer.Client(),
		searchURL: searchServer.URL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected application/json, got %q", got)
	}

	var body map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if body["result"] != "Mechanical Keyboard" {
		t.Errorf("unexpected response: %+v", body)
	}
}

func TestGatewayMissingQuery(t *testing.T) {
	server := &Server{}

	req := httptest.NewRequest(http.MethodGet, "/search", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
}

func TestGatewaySearchServiceUnavailable(t *testing.T) {

	searchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	searchURL := searchServer.URL
	searchServer.Close()

	server := &Server{
		client:    &http.Client{},
		searchURL: searchURL,
	}

	req := httptest.NewRequest(http.MethodGet, "/search?q=keyboard", nil)
	rec := httptest.NewRecorder()

	server.handleSearch(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected status 502, got %d", rec.Code)
	}
}
