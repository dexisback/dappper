package recording

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

// NEW: Test helper that creates a sample span.
func testSpan(id uint64) *trace.Span {
	return &trace.Span{
		TraceID:   100,
		SpanID:    id,
		Name:      "test-operation",
		StartTime: time.Now(),
		EndTime:   time.Now(),
		Annotations: []trace.Annotation{
			{
				Timestamp: time.Now(),
				Message:   "test annotation",
			},
		},
	}
}

// NEW: Test invalid writer configurations.
func TestNewWriterValidation(t *testing.T) {
	if _, err := NewWriter(nil, 10); err == nil {
		t.Fatal("expected error for nil output")
	}

	if _, err := NewWriter(io.Discard, 0); err == nil {
		t.Fatal("expected error for zero buffer size")
	}

	if _, err := NewWriter(io.Discard, -1); err == nil {
		t.Fatal("expected error for negative buffer size")
	}
}

// NEW: Test nil span rejection.
func TestWriteSpanRejectsNil(t *testing.T) {
	writer, err := NewWriter(io.Discard, 10)
	if err != nil {
		t.Fatal(err)
	}

	if err := writer.WriteSpan(nil); err == nil {
		t.Fatal("expected error for nil span")
	}

	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}

// NEW: Test JSONL serialization and record contents.
func TestWriterSerializesSpan(t *testing.T) {
	var output bytes.Buffer

	writer, err := NewWriter(&output, 10)
	if err != nil {
		t.Fatal(err)
	}

	span := testSpan(1)

	if err := writer.WriteSpan(span); err != nil {
		t.Fatalf("WriteSpan() error = %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// Each line must represent one valid JSON record.
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")

	if len(lines) != 1 {
		t.Fatalf("got %d records, want 1", len(lines))
	}

	var record SpanRecord

	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("invalid JSON record: %v", err)
	}

	if record.TraceID != span.TraceID {
		t.Errorf("TraceID = %d, want %d", record.TraceID, span.TraceID)
	}

	if record.SpanID != span.SpanID {
		t.Errorf("SpanID = %d, want %d", record.SpanID, span.SpanID)
	}

	if record.Name != span.Name {
		t.Errorf("Name = %q, want %q", record.Name, span.Name)
	}
}

// NEW: Test that Close drains all queued spans.
func TestWriterDrainsQueueOnClose(t *testing.T) {
	var output bytes.Buffer

	writer, err := NewWriter(&output, 10)
	if err != nil {
		t.Fatal(err)
	}

	const spanCount = 5

	for i := 0; i < spanCount; i++ {
		if err := writer.WriteSpan(testSpan(uint64(i + 1))); err != nil {
			t.Fatalf("WriteSpan() error = %v", err)
		}
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	lines := strings.Split(strings.TrimSpace(output.String()), "\n")

	if len(lines) != spanCount {
		t.Fatalf("got %d records, want %d", len(lines), spanCount)
	}
}

// NEW: Test that writes after Close are rejected.
func TestWriterRejectsWritesAfterClose(t *testing.T) {
	writer, err := NewWriter(io.Discard, 10)
	if err != nil {
		t.Fatal(err)
	}

	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	if err := writer.WriteSpan(testSpan(1)); err == nil {
		t.Fatal("expected error when writing after Close")
	}
}

// NEW: Test concurrent writes.
func TestWriterConcurrentWrites(t *testing.T) {
	var output bytes.Buffer

	writer, err := NewWriter(&output, 100)
	if err != nil {
		t.Fatal(err)
	}

	const goroutines = 10
	const spansPerGoroutine = 10

	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			for j := 0; j < spansPerGoroutine; j++ {
				spanID := uint64(id*spansPerGoroutine + j + 1)

				if err := writer.WriteSpan(testSpan(spanID)); err != nil {
					t.Errorf("WriteSpan() error = %v", err)
				}
			}
		}(i)
	}

	wg.Wait()

	if err := writer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	lines := strings.Split(strings.TrimSpace(output.String()), "\n")

	expected := goroutines * spansPerGoroutine

	if len(lines) != expected {
		t.Fatalf("got %d records, want %d", len(lines), expected)
	}
}

// NEW: Writer that always fails.
type failingWriter struct{}

func (f *failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("simulated write failure")
}

// NEW: Test propagation of underlying write errors.
func TestWriterReturnsWriteError(t *testing.T) {
	writer, err := NewWriter(&failingWriter{}, 10)
	if err != nil {
		t.Fatal(err)
	}

	if err := writer.WriteSpan(testSpan(1)); err != nil {
		t.Fatalf("WriteSpan() unexpectedly returned error: %v", err)
	}

	err = writer.Close()

	if err == nil {
		t.Fatal("expected write error from Close()")
	}

	if !strings.Contains(err.Error(), "simulated write failure") {
		t.Fatalf("unexpected error: %v", err)
	}
}
