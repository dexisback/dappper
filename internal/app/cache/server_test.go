package cache

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestCacheGetMiss(t *testing.T) {
	server := NewServer(nil)

	req := httptest.NewRequest(http.MethodGet, "/cache/products", nil)
	rec := httptest.NewRecorder()

	server.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", rec.Code)
	}
}

func TestCachePutAndGet(t *testing.T) {
	server := NewServer(nil)
	handler := server.Handler()

	// NEW: Store a JSON value.
	putReq := httptest.NewRequest(
		http.MethodPut,
		"/cache/products",
		strings.NewReader(`{"products":[{"id":"P001"}]}`),
	)
	putRec := httptest.NewRecorder()

	handler.ServeHTTP(putRec, putReq)

	if putRec.Code != http.StatusNoContent {
		t.Fatalf("expected status 204, got %d", putRec.Code)
	}

	// NEW: Retrieve the stored value.
	getReq := httptest.NewRequest(http.MethodGet, "/cache/products", nil)
	getRec := httptest.NewRecorder()

	handler.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", getRec.Code)
	}

	if got := getRec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected application/json, got %q", got)
	}

	expected := `{"products":[{"id":"P001"}]}`
	if got := strings.TrimSpace(getRec.Body.String()); got != expected {
		t.Fatalf("expected body %s, got %s", expected, got)
	}
}

func TestCachePutInvalidJSON(t *testing.T) {
	server := NewServer(nil)

	req := httptest.NewRequest(
		http.MethodPut,
		"/cache/products",
		strings.NewReader(`{"products":`),
	)
	rec := httptest.NewRecorder()

	server.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
}

func TestCacheConcurrentAccess(t *testing.T) {
	server := NewServer(nil)
	handler := server.Handler()

	const workers = 20

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			key := "products"

			putReq := httptest.NewRequest(
				http.MethodPut,
				"/cache/"+key,
				strings.NewReader(`{"worker":1}`),
			)
			putRec := httptest.NewRecorder()
			handler.ServeHTTP(putRec, putReq)

			getReq := httptest.NewRequest(
				http.MethodGet,
				"/cache/"+key,
				nil,
			)
			getRec := httptest.NewRecorder()
			handler.ServeHTTP(getRec, getReq)

			if getRec.Code != http.StatusOK {
				t.Errorf("worker %d: expected status 200, got %d", i, getRec.Code)
			}

			_, _ = io.Copy(io.Discard, getRec.Body)
		}(i)
	}

	wg.Wait()
}
