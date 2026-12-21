package collector

import (
	"context"
	"errors"
	"testing"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

type mockCollectionSampler struct {
	decisions map[uint64]bool
	calls     map[uint64]int
}

func (m *mockCollectionSampler) ShouldCollect(traceID uint64) bool {
	m.calls[traceID]++
	return m.decisions[traceID]
}

type mockDepot struct {
	records []recording.SpanRecord
	err     error
}

func (m *mockDepot) Store(
	ctx context.Context,
	records []recording.SpanRecord,
) error {
	if m.err != nil {
		return m.err
	}

	m.records = append(m.records, records...)
	return nil
}

func collectorTestRecords() []recording.SpanRecord {
	return []recording.SpanRecord{
		{TraceID: 100, SpanID: 1},
		{TraceID: 100, SpanID: 2},
		{TraceID: 200, SpanID: 3},
		{TraceID: 300, SpanID: 4},
	}
}

func TestNewCollectorRejectsNilDependencies(t *testing.T) {
	sampler := &mockCollectionSampler{}
	depot := &mockDepot{}

	if _, err := NewCollector(nil, depot); err == nil {
		t.Fatal("expected error for nil sampler")
	}

	if _, err := NewCollector(sampler, nil); err == nil {
		t.Fatal("expected error for nil depot")
	}
}

func TestCollectorKeepsOrDiscardsEntireTraces(t *testing.T) {
	sampler := &mockCollectionSampler{
		decisions: map[uint64]bool{
			100: true,
			200: false,
			300: true,
		},
		calls: make(map[uint64]int),
	}

	depot := &mockDepot{}

	c, err := NewCollector(sampler, depot)
	if err != nil {
		t.Fatalf("create collector: %v", err)
	}

	records := collectorTestRecords()

	if err := c.Collect(context.Background(), records); err != nil {
		t.Fatalf("collect records: %v", err)
	}

	if len(depot.records) != 3 {
		t.Fatalf("expected 3 accepted spans, got %d", len(depot.records))
	}

	expectedIDs := map[uint64]bool{
		1: true,
		2: true,
		4: true,
	}

	for _, record := range depot.records {
		if !expectedIDs[record.SpanID] {
			t.Errorf("unexpected span ID %d", record.SpanID)
		}
	}

	for traceID, calls := range sampler.calls {
		if calls != 1 {
			t.Errorf("expected one sampling decision for trace %d, got %d",
				traceID, calls)
		}
	}
}

func TestCollectorSkipsDepotWhenNoTracesAreAccepted(t *testing.T) {
	sampler := &mockCollectionSampler{
		decisions: map[uint64]bool{
			100: false,
			200: false,
			300: false,
		},
		calls: make(map[uint64]int),
	}

	depot := &mockDepot{}

	c, err := NewCollector(sampler, depot)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.Collect(context.Background(), collectorTestRecords()); err != nil {
		t.Fatalf("collect records: %v", err)
	}

	if len(depot.records) != 0 {
		t.Fatalf("expected no stored records, got %d", len(depot.records))
	}
}

func TestCollectorPropagatesDepotError(t *testing.T) {
	expectedErr := errors.New("depot unavailable")

	sampler := &mockCollectionSampler{
		decisions: map[uint64]bool{100: true},
		calls:     make(map[uint64]int),
	}

	depot := &mockDepot{err: expectedErr}

	c, err := NewCollector(sampler, depot)
	if err != nil {
		t.Fatal(err)
	}

	err = c.Collect(context.Background(), []recording.SpanRecord{
		{TraceID: 100, SpanID: 1},
	})

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected depot error %v, got %v", expectedErr, err)
	}
}

func TestCollectorHandlesEmptyBatch(t *testing.T) {
	sampler := &mockCollectionSampler{
		decisions: make(map[uint64]bool),
		calls:     make(map[uint64]int),
	}

	depot := &mockDepot{}

	c, err := NewCollector(sampler, depot)
	if err != nil {
		t.Fatal(err)
	}

	if err := c.Collect(context.Background(), nil); err != nil {
		t.Fatalf("collect empty batch: %v", err)
	}

	if len(depot.records) != 0 {
		t.Fatalf("expected no records, got %d", len(depot.records))
	}
}
