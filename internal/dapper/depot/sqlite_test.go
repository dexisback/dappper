package depot

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/recording"
	"github.com/dexisback/dappper/internal/dapper/trace"

	_ "github.com/mattn/go-sqlite3"
)

// create an isolated in-memory SQLite database for each test.
func newTestDepot(t *testing.T) (*sql.DB, *SQLiteDepot) {
	t.Helper()

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("open database: %v", err)
	}

	// keep all operations on the same in-memory database connection
	db.SetMaxOpenConns(1)

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	d, err := NewSQLiteDepot(db)
	if err != nil {
		t.Fatalf("create depot: %v", err)
	}

	return db, d
}

// create a sample span record
func testSpanRecord(traceID, spanID uint64) recording.SpanRecord {
	now := time.Now()

	return recording.SpanRecord{
		TraceID:   traceID,
		SpanID:    spanID,
		Name:      "GET /products",
		StartTime: now,
		EndTime:   now.Add(100 * time.Millisecond),
		Annotations: []trace.Annotation{
			{
				Timestamp: now,
				Message:   "Client Send",
			},
		},
	}
}

// verify that the constructor rejects a nil database
func TestNewSQLiteDepotRejectsNilDB(t *testing.T) {
	_, err := NewSQLiteDepot(nil)
	if err == nil {
		t.Fatal("expected error for nil database")
	}
}

// verify that a span is persisted
func TestSQLiteDepotStoresSpan(t *testing.T) {
	db, d := newTestDepot(t)

	record := testSpanRecord(100, 200)

	if err := d.Store(context.Background(), []recording.SpanRecord{record}); err != nil {
		t.Fatalf("store span: %v", err)
	}

	var payload []byte
	err := db.QueryRow(
		`SELECT payload FROM spans WHERE trace_id = ? AND span_id = ?`,
		"100",
		"200",
	).Scan(&payload)

	if err != nil {
		t.Fatalf("retrieve span: %v", err)
	}

	var stored recording.SpanRecord
	if err := json.Unmarshal(payload, &stored); err != nil {
		t.Fatalf("decode stored span: %v", err)
	}

	if stored.TraceID != record.TraceID {
		t.Fatalf("expected trace ID %d, got %d", record.TraceID, stored.TraceID)
	}

	if stored.SpanID != record.SpanID {
		t.Fatalf("expected span ID %d, got %d", record.SpanID, stored.SpanID)
	}

	if stored.Name != record.Name {
		t.Fatalf("expected name %q, got %q", record.Name, stored.Name)
	}
}

// Verifies that client-side and server-side partial records merge.
func TestSQLiteDepotMergesPartialRecords(t *testing.T) {
	db, d := newTestDepot(t)

	now := time.Now()

	clientRecord := recording.SpanRecord{
		TraceID:   100,
		SpanID:    200,
		Name:      "GET /products",
		StartTime: now,
		Annotations: []trace.Annotation{
			{
				Timestamp: now,
				Message:   "Client Send",
			},
		},
	}

	serverRecord := recording.SpanRecord{
		TraceID: 100,
		SpanID:  200,
		EndTime: now.Add(100 * time.Millisecond),
		Annotations: []trace.Annotation{
			{
				Timestamp: now.Add(time.Millisecond),
				Message:   "Server Recv",
			},
			{
				Timestamp: now.Add(90 * time.Millisecond),
				Message:   "Server Send",
			},
		},
	}

	if err := d.Store(context.Background(), []recording.SpanRecord{clientRecord}); err != nil {
		t.Fatalf("store client record: %v", err)
	}

	if err := d.Store(context.Background(), []recording.SpanRecord{serverRecord}); err != nil {
		t.Fatalf("store server record: %v", err)
	}

	var payload []byte
	err := db.QueryRow(
		`SELECT payload FROM spans WHERE trace_id = ? AND span_id = ?`,
		"100",
		"200",
	).Scan(&payload)

	if err != nil {
		t.Fatalf("retrieve merged span: %v", err)
	}

	var merged recording.SpanRecord
	if err := json.Unmarshal(payload, &merged); err != nil {
		t.Fatalf("decode merged span: %v", err)
	}

	if len(merged.Annotations) != 3 {
		t.Fatalf("expected 3 annotations, got %d", len(merged.Annotations))
	}

	if merged.StartTime.IsZero() {
		t.Fatal("expected start time to be preserved")
	}

	if merged.EndTime.IsZero() {
		t.Fatal("expected end time to be populated")
	}

	if !merged.EndTime.Equal(serverRecord.EndTime) {
		t.Fatalf("expected end time %v, got %v", serverRecord.EndTime, merged.EndTime)
	}
}

// Verifies that delivering the same record twice doesn't duplicate events.
func TestSQLiteDepotDoesNotDuplicateAnnotations(t *testing.T) {
	db, d := newTestDepot(t)

	record := testSpanRecord(100, 200)

	for i := 0; i < 2; i++ {
		if err := d.Store(context.Background(), []recording.SpanRecord{record}); err != nil {
			t.Fatalf("store record: %v", err)
		}
	}

	var payload []byte
	err := db.QueryRow(
		`SELECT payload FROM spans WHERE trace_id = ? AND span_id = ?`,
		"100",
		"200",
	).Scan(&payload)

	if err != nil {
		t.Fatalf("retrieve span: %v", err)
	}

	var stored recording.SpanRecord
	if err := json.Unmarshal(payload, &stored); err != nil {
		t.Fatalf("decode span: %v", err)
	}

	if len(stored.Annotations) != 1 {
		t.Fatalf("expected 1 annotation, got %d", len(stored.Annotations))
	}
}

// verifies  that Store respects context cancellation.
func TestSQLiteDepotRespectsCancelledContext(t *testing.T) {
	_, d := newTestDepot(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := d.Store(ctx, []recording.SpanRecord{
		testSpanRecord(100, 200),
	})

	if err == nil {
		t.Fatal("expected error for cancelled context")
	}
}
