package dapi

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/depot"
	"github.com/dexisback/dappper/internal/dapper/recording"
)

var _ SpanFinder = (*depot.SQLiteDepot)(nil)

// mock implementation of SpanFinder
type mockSpanFinder struct {
	records   []recording.SpanRecord
	err       error
	called    bool
	gotStart  time.Time
	gotEnd    time.Time
	gotLimit  int
}

func (m *mockSpanFinder) FindSpans(
	ctx context.Context,
	start time.Time,
	end time.Time,
	limit int,
) ([]recording.SpanRecord, error) {
	m.called = true
	m.gotStart = start
	m.gotEnd = end
	m.gotLimit = limit

	if m.err != nil {
		return nil, m.err
	}

	return m.records, nil
}

func indexTestRecord(traceID, spanID uint64, start, end time.Time) recording.SpanRecord {
	return recording.SpanRecord{
		TraceID:   traceID,
		SpanID:    spanID,
		StartTime: start,
		EndTime:   end,
	}
}

func TestNewIndexServiceRejectsNilFinder(t *testing.T) {
	_, err := NewIndexService(nil)
	if err == nil {
		t.Fatal("expected error for nil finder")
	}
}

func TestFindTracesValidation(t *testing.T) {
	finder := &mockSpanFinder{}
	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()

	tests := []struct {
		name  string
		start time.Time
		end   time.Time
		limit int
	}{
		{"zero start", time.Time{}, now, 10},
		{"zero end", now, time.Time{}, 10},
		{"invalid range", now, now, 10},
		{"negative range", now, now.Add(-time.Second), 10},
		{"zero limit", now, now.Add(time.Second), 0},
		{"negative limit", now, now.Add(time.Second), -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := service.FindTraces(
				context.Background(),
				tt.start,
				tt.end,
				tt.limit,
			)

			if err == nil {
				t.Fatal("expected validation error")
			}

			if finder.called {
				t.Fatal("expected validation to fail before querying SpanFinder")
			}
		})
	}
}

func TestFindTracesGroupsSpans(t *testing.T) {
	now := time.Now()
	queryStart := now.Add(-time.Second)
	queryEnd := now.Add(5 * time.Second)
	const queryLimit = 100

	finder := &mockSpanFinder{
		records: []recording.SpanRecord{
			// Out-of-order spans for trace 100 so StartTime shrinking is exercised.
			indexTestRecord(100, 1002, now.Add(time.Second), now.Add(3*time.Second)),
			indexTestRecord(100, 1001, now, now.Add(time.Second)),
			indexTestRecord(200, 2001, now.Add(2*time.Second), now.Add(4*time.Second)),
		},
	}

	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	results, err := service.FindTraces(
		context.Background(),
		queryStart,
		queryEnd,
		queryLimit,
	)
	if err != nil {
		t.Fatalf("find traces: %v", err)
	}

	if !finder.called {
		t.Fatal("expected FindSpans to be called")
	}

	if !finder.gotStart.Equal(queryStart) || !finder.gotEnd.Equal(queryEnd) || finder.gotLimit != queryLimit {
		t.Fatalf("unexpected FindSpans args: got (%v, %v, %d), want (%v, %v, %d)",
			finder.gotStart, finder.gotEnd, finder.gotLimit, queryStart, queryEnd, queryLimit)
	}

	if len(results) != 2 {
		t.Fatalf("expected 2 traces, got %d", len(results))
	}

	if results[0].TraceID != 200 {
		t.Fatalf("expected newest trace 200, got %d", results[0].TraceID)
	}
	if results[0].SpanCount != 1 {
		t.Fatalf("expected 1 span for trace 200, got %d", results[0].SpanCount)
	}
	if !results[0].StartTime.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("unexpected trace 200 start time: %v", results[0].StartTime)
	}
	if !results[0].EndTime.Equal(now.Add(4 * time.Second)) {
		t.Fatalf("unexpected trace 200 end time: %v", results[0].EndTime)
	}

	if results[1].TraceID != 100 {
		t.Fatalf("expected trace 100, got %d", results[1].TraceID)
	}
	if results[1].SpanCount != 2 {
		t.Fatalf("expected 2 spans, got %d", results[1].SpanCount)
	}
	if !results[1].StartTime.Equal(now) {
		t.Fatalf("unexpected start time: %v", results[1].StartTime)
	}
	if !results[1].EndTime.Equal(now.Add(3 * time.Second)) {
		t.Fatalf("unexpected end time: %v", results[1].EndTime)
	}
}

func TestFindTracesEmpty(t *testing.T) {
	finder := &mockSpanFinder{}
	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	results, err := service.FindTraces(context.Background(), now, now.Add(time.Second), 10)
	if err != nil {
		t.Fatalf("find traces: %v", err)
	}

	if len(results) != 0 {
		t.Fatalf("expected 0 traces, got %d", len(results))
	}
}

func TestFindTracesHandlesPartialZeroTimestamps(t *testing.T) {
	now := time.Now()

	finder := &mockSpanFinder{
		records: []recording.SpanRecord{
			indexTestRecord(100, 1001, time.Time{}, now.Add(2*time.Second)),
			indexTestRecord(100, 1002, now, time.Time{}),
		},
	}

	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	results, err := service.FindTraces(context.Background(), now.Add(-time.Second), now.Add(3*time.Second), 10)
	if err != nil {
		t.Fatalf("find traces: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(results))
	}

	if !results[0].StartTime.Equal(now) {
		t.Fatalf("expected non-zero start time %v, got %v", now, results[0].StartTime)
	}

	if !results[0].EndTime.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("expected non-zero end time %v, got %v", now.Add(2*time.Second), results[0].EndTime)
	}
}

func TestFindTracesAppliesLimitAndDeterministicTieBreak(t *testing.T) {
	now := time.Now()

	finder := &mockSpanFinder{
		records: []recording.SpanRecord{
			indexTestRecord(100, 1001, now, now.Add(time.Second)),
			indexTestRecord(200, 2001, now.Add(time.Second), now.Add(2*time.Second)),
			indexTestRecord(300, 3001, now.Add(time.Second), now.Add(3*time.Second)),
		},
	}

	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	results, err := service.FindTraces(context.Background(), now.Add(-time.Second), now.Add(4*time.Second), 2)
	if err != nil {
		t.Fatalf("find traces: %v", err)
	}

	if len(results) != 2 {
		t.Fatalf("expected 2 traces after limit, got %d", len(results))
	}

	if results[0].TraceID != 300 || results[1].TraceID != 200 {
		t.Fatalf("expected deterministic newest-first TraceID tie-break [300, 200], got [%d, %d]",
			results[0].TraceID, results[1].TraceID)
	}
}

func TestFindTracesPropagatesStorageError(t *testing.T) {
	expectedErr := errors.New("storage unavailable")

	finder := &mockSpanFinder{err: expectedErr}

	service, err := NewIndexService(finder)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()

	_, err = service.FindTraces(
		context.Background(),
		now,
		now.Add(time.Second),
		10,
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected storage error %v, got %v", expectedErr, err)
	}
}
