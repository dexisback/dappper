package depot

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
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

func TestSQLiteDepotFindSpansReturnsCompleteTracesAndNormalizesTime(t *testing.T) {
	_, d := newTestDepot(t)

	// Whole-second UTC start vs fractional-second query bound and non-UTC timezone.
	base := time.Date(2026, 12, 22, 4, 0, 0, 0, time.UTC)
	ist := time.FixedZone("IST", 5*3600+30*60)

	records := []recording.SpanRecord{
		// Trace 100 (older): 2 spans
		{
			TraceID:   100,
			SpanID:    1,
			Name:      "root",
			StartTime: base,
			EndTime:   base.Add(200 * time.Millisecond),
		},
		{
			TraceID:   100,
			SpanID:    2,
			Name:      "child",
			StartTime: base.Add(10 * time.Millisecond),
			EndTime:   base.Add(100 * time.Millisecond),
		},
		// Trace 200 (newer): 3 spans, including sub-millisecond difference
		{
			TraceID:   200,
			SpanID:    1,
			Name:      "root",
			StartTime: base.Add(300*time.Millisecond + 100*time.Microsecond),
			EndTime:   base.Add(600 * time.Millisecond),
		},
		{
			TraceID:   200,
			SpanID:    2,
			Name:      "child-a",
			StartTime: base.Add(350 * time.Millisecond),
			EndTime:   base.Add(450 * time.Millisecond),
		},
		{
			TraceID:   200,
			SpanID:    3,
			Name:      "child-b",
			StartTime: base.Add(460 * time.Millisecond),
			EndTime:   time.Time{}, // partial span without EndTime
		},
	}

	if err := d.Store(context.Background(), records); err != nil {
		t.Fatalf("store records: %v", err)
	}

	// Query up to trace limit=1 using IST timezone; should return all 3 spans of newest trace 200.
	found, err := d.FindSpans(
		context.Background(),
		base.In(ist),
		base.Add(500*time.Millisecond).In(ist),
		1,
	)
	if err != nil {
		t.Fatalf("find spans: %v", err)
	}

	if len(found) != 3 {
		t.Fatalf("expected all 3 spans of newest trace 200, got %d", len(found))
	}
	for _, rec := range found {
		if rec.TraceID != 200 {
			t.Fatalf("expected trace 200, got %d", rec.TraceID)
		}
	}

	// Whole-second start boundary should match fractional end bound (04:00:00Z <= 04:00:00.050Z).
	foundEarly, err := d.FindSpans(
		context.Background(),
		base,
		base.Add(50*time.Millisecond),
		10,
	)
	if err != nil {
		t.Fatalf("find early spans: %v", err)
	}
	if len(foundEarly) != 2 {
		t.Fatalf("expected both spans of trace 100, got %d", len(foundEarly))
	}
}

func TestSQLiteDepotFindSpansIncludesPartialOnlyTracesAndFallsBackOrdering(t *testing.T) {
	_, d := newTestDepot(t)

	base := time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC)

	records := []recording.SpanRecord{
		// Trace 100: only StartTime populated
		{
			TraceID:   100,
			SpanID:    10,
			Name:      "client-only",
			StartTime: base.Add(10 * time.Millisecond),
		},
		// Trace 200: only EndTime populated (newer)
		{
			TraceID: 200,
			SpanID:  2,
			Name:    "server-only",
			EndTime: base.Add(20 * time.Millisecond),
		},
		// Trace 300: empty timestamps (must not match)
		{
			TraceID: 300,
			SpanID:  1,
			Name:    "no-timestamps",
		},
	}

	if err := d.Store(context.Background(), records); err != nil {
		t.Fatalf("store partial records: %v", err)
	}

	// Limit=1 should pick newer trace 200 (ordered by fallback EndTime > trace 100 StartTime).
	foundTop, err := d.FindSpans(context.Background(), base, base.Add(time.Second), 1)
	if err != nil {
		t.Fatalf("find partial spans (limit 1): %v", err)
	}
	if len(foundTop) != 1 || foundTop[0].TraceID != 200 {
		t.Fatalf("expected trace 200 for limit=1, got %+v", foundTop)
	}

	foundAll, err := d.FindSpans(context.Background(), base, base.Add(time.Second), 10)
	if err != nil {
		t.Fatalf("find partial spans: %v", err)
	}
	if len(foundAll) != 2 {
		t.Fatalf("expected 2 matching partial traces (100 and 200), got %d", len(foundAll))
	}
}

func TestSQLiteDepotMigratesLegacySchemaAndOrdersSpanIDsNumerically(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	// Simulate an older database without start_time/end_time columns.
	if _, err := db.Exec(`
		CREATE TABLE spans (
			trace_id TEXT NOT NULL,
			span_id TEXT NOT NULL,
			payload BLOB NOT NULL,
			PRIMARY KEY (trace_id, span_id)
		);
	`); err != nil {
		t.Fatalf("create legacy table: %v", err)
	}

	base := time.Date(2026, 12, 22, 6, 0, 0, 0, time.UTC)
	legacyRecords := []recording.SpanRecord{
		{TraceID: 500, SpanID: 10, Name: "span-10", StartTime: base, EndTime: base.Add(time.Millisecond)},
		{TraceID: 500, SpanID: 2, Name: "span-2", StartTime: base, EndTime: base.Add(time.Millisecond)},
	}
	for _, rec := range legacyRecords {
		encoded, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal legacy record: %v", err)
		}
		if _, err := db.Exec(
			`INSERT INTO spans (trace_id, span_id, payload) VALUES (?, ?, ?)`,
			"500",
			strconv.FormatUint(rec.SpanID, 10),
			encoded,
		); err != nil {
			t.Fatalf("insert legacy record: %v", err)
		}
	}

	d, err := NewSQLiteDepot(db)
	if err != nil {
		t.Fatalf("migrate depot: %v", err)
	}

	// Re-opening should be idempotent.
	d, err = NewSQLiteDepot(db)
	if err != nil {
		t.Fatalf("reopen migrated depot: %v", err)
	}

	found, err := d.FindSpans(context.Background(), base.Add(-time.Millisecond), base.Add(time.Second), 10)
	if err != nil {
		t.Fatalf("find migrated spans: %v", err)
	}
	if len(found) != 2 {
		t.Fatalf("expected 2 migrated spans, got %d", len(found))
	}

	traceSpans, err := d.GetTrace(context.Background(), 500)
	if err != nil {
		t.Fatalf("get migrated trace: %v", err)
	}
	if len(traceSpans) != 2 || traceSpans[0].SpanID != 2 || traceSpans[1].SpanID != 10 {
		t.Fatalf("expected numeric span ID order [2, 10], got %+v", traceSpans)
	}
}
