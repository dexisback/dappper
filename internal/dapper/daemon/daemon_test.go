package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

type mockCollector struct {
	batches [][]recording.SpanRecord
	err     error
}

func (m *mockCollector) Collect(
	ctx context.Context,
	records []recording.SpanRecord,
) error {
	if m.err != nil {
		return m.err
	}

	batch := append([]recording.SpanRecord(nil), records...)
	m.batches = append(m.batches, batch)

	return nil
}

func writeTestLog(
	t *testing.T,
	path string,
	records []recording.SpanRecord,
) {
	t.Helper()

	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("create log file: %v", err)
	}

	encoder := json.NewEncoder(file)

	for _, record := range records {
		if err := encoder.Encode(record); err != nil {
			file.Close()
			t.Fatalf("encode record: %v", err)
		}
	}

	if err := file.Close(); err != nil {
		t.Fatalf("close log file: %v", err)
	}
}

func daemonTestRecords(count int) []recording.SpanRecord {
	records := make([]recording.SpanRecord, count)

	for i := range records {
		records[i] = recording.SpanRecord{
			TraceID:   uint64(i + 1),
			SpanID:    uint64(i + 100),
			Name:      "test-span",
			StartTime: time.Now(),
			EndTime:   time.Now().Add(time.Millisecond),
		}
	}

	return records
}

func TestDaemonCollectsRecordsInBatches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	records := daemonTestRecords(3)
	writeTestLog(t, path, records)

	collector := &mockCollector{}

	d, err := NewDaemon(
		[]string{path},
		collector,
		time.Second,
		2,
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("first collection: %v", err)
	}

	if len(collector.batches) != 1 {
		t.Fatalf("expected 1 batch, got %d", len(collector.batches))
	}

	if len(collector.batches[0]) != 2 {
		t.Fatalf("expected 2 records in first batch, got %d",
			len(collector.batches[0]))
	}

	// NEW: Second collection should consume the remaining record.
	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("second collection: %v", err)
	}

	if len(collector.batches) != 2 {
		t.Fatalf("expected 2 batches, got %d", len(collector.batches))
	}

	if len(collector.batches[1]) != 1 {
		t.Fatalf("expected 1 record in second batch, got %d",
			len(collector.batches[1]))
	}
}

func TestDaemonDoesNotAdvanceOffsetOnCollectionFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	records := daemonTestRecords(2)
	writeTestLog(t, path, records)

	expectedErr := errors.New("collector unavailable")
	collector := &mockCollector{err: expectedErr}

	d, err := NewDaemon(
		[]string{path},
		collector,
		time.Second,
		10,
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	// NEW: Collection fails.
	err = d.collectOnce(context.Background())
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected collection error %v, got %v", expectedErr, err)
	}

	// NEW: Offset must remain unchanged so records can be retried.
	if d.offsets[path] != 0 {
		t.Fatalf("expected offset 0 after failure, got %d", d.offsets[path])
	}

	collector.err = nil

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("retry collection: %v", err)
	}

	if len(collector.batches) != 1 {
		t.Fatalf("expected 1 successful batch, got %d", len(collector.batches))
	}

	if len(collector.batches[0]) != 2 {
		t.Fatalf("expected 2 retried records, got %d", len(collector.batches[0]))
	}
}

func TestDaemonReadBatchRejectsMalformedRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")

	if err := os.WriteFile(path, []byte("{invalid-json}\n"), 0600); err != nil {
		t.Fatalf("write malformed log: %v", err)
	}

	collector := &mockCollector{}

	d, err := NewDaemon(
		[]string{path},
		collector,
		time.Second,
		10,
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	_, _, err = d.readBatch(path)
	if err == nil {
		t.Fatal("expected error for malformed JSON record")
	}
}

func TestDaemonDoesNotCollectSameRecordsTwiceAfterSuccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	writeTestLog(t, path, daemonTestRecords(2))

	collector := &mockCollector{}

	d, err := NewDaemon(
		[]string{path},
		collector,
		time.Second,
		10,
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("first collection: %v", err)
	}

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("second collection: %v", err)
	}

	if len(collector.batches) != 1 {
		t.Fatalf("expected exactly 1 batch, got %d", len(collector.batches))
	}
}
