package ui

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/dapi"
	"github.com/dexisback/dappper/internal/dapper/recording"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

type fakeReader struct {
	records []recording.SpanRecord
	err     error
}

func (f *fakeReader) GetTrace(
	ctx context.Context,
	traceID uint64,
) ([]recording.SpanRecord, error) {
	return f.records, f.err
}

type fakeFinder struct {
	records []recording.SpanRecord
	err     error
}

func (f *fakeFinder) FindSpans(
	ctx context.Context,
	start, end time.Time,
	limit int,
) ([]recording.SpanRecord, error) {
	return f.records, f.err
}

func newTestHandler(
	t *testing.T,
	reader *fakeReader,
	finder *fakeFinder,
) *Handler {
	t.Helper()

	query, err := dapi.NewQueryService(reader)
	if err != nil {
		t.Fatal(err)
	}

	index, err := dapi.NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	handler, err := NewHandler(query, index)
	if err != nil {
		t.Fatal(err)
	}

	return handler
}

func TestGetTrace(t *testing.T) {
	reader := &fakeReader{
		records: []recording.SpanRecord{
			{
				TraceID:   123,
				SpanID:    456,
				Name:      "GET /search",
				StartTime: time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC),
			},
		},
	}

	handler := newTestHandler(t, reader, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(
		http.MethodGet,
		"/api/traces/123",
		nil,
	)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	var result trace.Trace
	if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	if result.TraceID != 123 {
		t.Errorf("expected trace ID 123, got %d", result.TraceID)
	}

	if len(result.Spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(result.Spans))
	}

	if result.Spans[0].Name != "GET /search" {
		t.Errorf("unexpected span name: %s", result.Spans[0].Name)
	}
}

func TestGetTraceInvalidID(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/traces/invalid", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, rec.Code)
	}
}

func TestGetTraceStorageError(t *testing.T) {
	reader := &fakeReader{
		err: errors.New("storage unavailable"),
	}

	handler := newTestHandler(t, reader, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/traces/123", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusInternalServerError,
			rec.Code,
		)
	}
}

func TestFindTraces(t *testing.T) {
	start := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	finder := &fakeFinder{
		records: []recording.SpanRecord{
			{
				TraceID:   123,
				SpanID:    1,
				StartTime: start.Add(time.Minute),
				EndTime:   start.Add(2 * time.Minute),
			},
			{
				TraceID:   123,
				SpanID:    2,
				StartTime: start.Add(2 * time.Minute),
				EndTime:   start.Add(3 * time.Minute),
			},
			{
				TraceID:   456,
				SpanID:    3,
				StartTime: start.Add(5 * time.Minute),
				EndTime:   start.Add(6 * time.Minute),
			},
		},
	}

	handler := newTestHandler(t, &fakeReader{}, finder)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano) +
		"&limit=10"

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	var result []dapi.TraceSummary
	if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	if len(result) != 2 {
		t.Fatalf("expected 2 trace summaries, got %d", len(result))
	}

	if result[0].TraceID != 456 {
		t.Errorf("expected newest trace first (456), got %d", result[0].TraceID)
	}

	if result[1].TraceID != 123 {
		t.Errorf("expected second trace ID 123, got %d", result[1].TraceID)
	}

	if result[1].SpanCount != 2 {
		t.Errorf("expected 2 spans in trace 123, got %d", result[1].SpanCount)
	}
}

func TestFindTracesInvalidParameters(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{
			name: "missing start",
			url:  "/api/traces?end=2026-12-22T11:00:00Z",
		},
		{
			name: "invalid start",
			url:  "/api/traces?start=invalid&end=2026-12-22T11:00:00Z",
		},
		{
			name: "invalid end",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=invalid",
		},
		{
			name: "invalid limit",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=abc",
		},
		{
			name: "non-positive limit",
			url:  "/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

			mux := http.NewServeMux()
			handler.RegisterRoutes(mux)

			req := httptest.NewRequest(http.MethodGet, tt.url, nil)
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf(
					"expected status %d, got %d",
					http.StatusBadRequest,
					rec.Code,
				)
			}
		})
	}
}

func TestFindTracesStorageError(t *testing.T) {
	finder := &fakeFinder{
		err: errors.New("storage unavailable"),
	}

	handler := newTestHandler(t, &fakeReader{}, finder)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusInternalServerError,
			rec.Code,
		)
	}
}

func TestFindTracesDefaultLimit(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
}

func TestFindTracesRejectsNegativeLimit(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	start := time.Now().UTC()
	end := start.Add(time.Hour)

	url := "/api/traces?start=" +
		start.Format(time.RFC3339Nano) +
		"&end=" +
		end.Format(time.RFC3339Nano) +
		"&limit=" +
		strconv.Itoa(-1)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, rec.Code)
	}
}

func TestServeUI(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	contentType := rec.Header().Get("Content-Type")
	if contentType != "text/html; charset=utf-8" {
		t.Errorf("unexpected content type: %s", contentType)
	}

	if !strings.Contains(rec.Body.String(), "Dapper Trace Viewer") {
		t.Error("expected dashboard HTML in response")
	}
}

func TestServeUIRejectsUnknownPath(t *testing.T) {
	handler := newTestHandler(t, &fakeReader{}, &fakeFinder{})

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/unknown", nil)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected status %d, got %d", http.StatusNotFound, rec.Code)
	}
}
