package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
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

func appendTestLog(t *testing.T, path string, records []recording.SpanRecord) {
	t.Helper()

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatalf("open log file for append: %v", err)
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

func collectTraceIDs(batches [][]recording.SpanRecord) []uint64 {
	var ids []uint64
	for _, batch := range batches {
		for _, rec := range batch {
			ids = append(ids, rec.TraceID)
		}
	}
	return ids
}

type flakyCollector struct {
	mu          sync.Mutex
	failCount   int
	attempts    int
	batches     [][]recording.SpanRecord
	deliveryKey []string
	onSuccess   chan struct{}
}

func (f *flakyCollector) Collect(ctx context.Context, records []recording.SpanRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.attempts++
	if f.attempts <= f.failCount {
		return errors.New("temporary collector outage")
	}

	if key, ok := DeliveryKeyFromContext(ctx); ok {
		f.deliveryKey = append(f.deliveryKey, key)
	}
	f.batches = append(f.batches, append([]recording.SpanRecord(nil), records...))
	if f.onSuccess != nil {
		select {
		case f.onSuccess <- struct{}{}:
		default:
		}
	}
	return nil
}

func TestDaemonBackoffDelayCapsAtMax(t *testing.T) {
	collector := &mockCollector{}
	d, err := NewDaemon(
		[]string{"/tmp/does-not-matter.jsonl"},
		collector,
		time.Second,
		10,
		WithBackoff(10*time.Millisecond, 35*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if got := d.backoffDelay(1); got != 10*time.Millisecond {
		t.Fatalf("attempt 1 backoff = %v, want 10ms", got)
	}
	if got := d.backoffDelay(2); got != 20*time.Millisecond {
		t.Fatalf("attempt 2 backoff = %v, want 20ms", got)
	}
	if got := d.backoffDelay(3); got != 35*time.Millisecond {
		t.Fatalf("attempt 3 backoff = %v, want capped 35ms", got)
	}
	if got := d.backoffDelay(100); got != 35*time.Millisecond {
		t.Fatalf("attempt 100 backoff = %v, want capped 35ms", got)
	}
}

func TestDaemonRunRetriesTemporaryCollectorFailureWithBackoff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	writeTestLog(t, path, daemonTestRecords(2))

	collector := &flakyCollector{
		failCount: 2,
		onSuccess: make(chan struct{}, 1),
	}

	d, err := NewDaemon(
		[]string{path},
		collector,
		5*time.Millisecond,
		10,
		WithBackoff(5*time.Millisecond, 20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
	}()

	select {
	case <-collector.onSuccess:
		cancel()
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for daemon to recover from collector failure")
	}

	runErr := <-done
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", runErr)
	}

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.attempts < 3 {
		t.Fatalf("expected at least 3 attempts (2 failures + 1 success), got %d", collector.attempts)
	}
	if len(collector.batches) != 1 || len(collector.batches[0]) != 2 {
		t.Fatalf("expected 1 batch of 2 records after recovery, got %+v", collector.batches)
	}
}

func TestDaemonRunRecoversFromTemporaryFilesystemFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "traces.jsonl")

	collector := &flakyCollector{
		onSuccess: make(chan struct{}, 1),
	}

	d, err := NewDaemon(
		[]string{path},
		collector,
		5*time.Millisecond,
		10,
		WithBackoff(5*time.Millisecond, 20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
	}()

	// Create the missing log file after Run has started failing on os.Stat.
	time.Sleep(25 * time.Millisecond)
	writeTestLog(t, path, daemonTestRecords(2))

	select {
	case <-collector.onSuccess:
		cancel()
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for daemon to recover from missing file")
	}

	if runErr := <-done; !errors.Is(runErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", runErr)
	}

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.batches) != 1 || len(collector.batches[0]) != 2 {
		t.Fatalf("expected 1 batch of 2 records once file appeared, got %+v", collector.batches)
	}
}

func TestDaemonAttachesDeterministicDeliveryKeyAndIdempotentCollectorDeduplicates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	writeTestLog(t, path, daemonTestRecords(2))

	inner := &mockCollector{}
	idem, err := NewIdempotentCollector(inner, 64)
	if err != nil {
		t.Fatalf("create idempotent collector: %v", err)
	}

	// Simulate an upstream collector receiving a batch and failing before acking:
	// the inner collector stores the batch via idem, then wrapper returns an error once.
	postCommitFailOnce := true
	wrapper := &partialAckCollector{
		next: idem,
		failAfterNext: func() bool {
			if postCommitFailOnce {
				postCommitFailOnce = false
				return true
			}
			return false
		},
	}

	d, err := NewDaemon([]string{path}, wrapper, time.Second, 10)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if err := d.collectOnce(context.Background()); err == nil {
		t.Fatal("expected simulated post-commit ack failure")
	}
	if len(inner.batches) != 1 {
		t.Fatalf("expected inner collector to receive 1 batch on first attempt, got %d", len(inner.batches))
	}

	// Retry sends the same deterministic delivery key, so idem ignores the duplicate retry.
	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("retry collection: %v", err)
	}
	if len(inner.batches) != 1 {
		t.Fatalf("expected idempotent retry to leave inner batches at 1, got %d", len(inner.batches))
	}

	// New records produce a new delivery key and are delivered normally.
	appendTestLog(t, path, []recording.SpanRecord{{
		TraceID:   999,
		SpanID:    999,
		Name:      "new-span",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(time.Millisecond),
	}})
	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("collect new batch: %v", err)
	}
	if len(inner.batches) != 2 {
		t.Fatalf("expected 2 total inner batches after new record, got %d", len(inner.batches))
	}
}

type partialAckCollector struct {
	next          Collector
	failAfterNext func() bool
}

func (p *partialAckCollector) Collect(ctx context.Context, records []recording.SpanRecord) error {
	if err := p.next.Collect(ctx, records); err != nil {
		return err
	}
	if p.failAfterNext != nil && p.failAfterNext() {
		return errors.New("lost ack after collect")
	}
	return nil
}

func TestDaemonDoesNotRedeliverWhenStateSaveFails(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "traces.jsonl")
	writeTestLog(t, logPath, daemonTestRecords(2))

	blocker := filepath.Join(dir, "stateparent")
	statePath := filepath.Join(blocker, "state.json")

	collector := &mockCollector{}
	d, err := NewDaemon(
		[]string{logPath},
		collector,
		time.Second,
		10,
		WithStateFile(statePath),
	)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	// Simulate a transient filesystem failure during saveState by placing a
	// regular file where the state directory needs to be created.
	if err := os.WriteFile(blocker, []byte("not-a-dir"), 0600); err != nil {
		t.Fatalf("create blocker file: %v", err)
	}

	if err := d.collectOnce(context.Background()); err == nil {
		t.Fatal("expected state save failure")
	}
	if len(collector.batches) != 1 {
		t.Fatalf("expected 1 delivered batch, got %d", len(collector.batches))
	}

	// Remove blocker so state saving can succeed on retry; collector must not be called again.
	if err := os.Remove(blocker); err != nil {
		t.Fatalf("remove blocker: %v", err)
	}
	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("retry after state dir fixed: %v", err)
	}
	if len(collector.batches) != 1 {
		t.Fatalf("expected no duplicate delivery on state save retry, got %d batches", len(collector.batches))
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("expected persisted state file to exist: %v", err)
	}
}

func TestDaemonPersistsOffsetAcrossRestarts(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "traces.jsonl")
	statePath := filepath.Join(dir, "daemon-state.json")
	writeTestLog(t, logPath, daemonTestRecords(3))

	collector1 := &mockCollector{}
	d1, err := NewDaemon(
		[]string{logPath},
		collector1,
		time.Second,
		2,
		WithStateFile(statePath),
	)
	if err != nil {
		t.Fatalf("create daemon 1: %v", err)
	}

	if err := d1.collectOnce(context.Background()); err != nil {
		t.Fatalf("daemon 1 collect: %v", err)
	}
	if ids := collectTraceIDs(collector1.batches); len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("daemon 1 expected trace IDs [1 2], got %v", ids)
	}

	// Restart with a fresh Daemon pointing to the same state file.
	collector2 := &mockCollector{}
	d2, err := NewDaemon(
		[]string{logPath},
		collector2,
		time.Second,
		2,
		WithStateFile(statePath),
	)
	if err != nil {
		t.Fatalf("create daemon 2: %v", err)
	}

	if err := d2.collectOnce(context.Background()); err != nil {
		t.Fatalf("daemon 2 collect: %v", err)
	}
	if ids := collectTraceIDs(collector2.batches); len(ids) != 1 || ids[0] != 3 {
		t.Fatalf("daemon 2 expected remaining trace ID [3], got %v", ids)
	}
}

func TestDaemonRejectsCorruptStateFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "traces.jsonl")
	statePath := filepath.Join(dir, "daemon-state.json")

	if err := os.WriteFile(statePath, []byte("{corrupt"), 0600); err != nil {
		t.Fatalf("write corrupt state: %v", err)
	}

	if _, err := NewDaemon(
		[]string{logPath},
		&mockCollector{},
		time.Second,
		10,
		WithStateFile(statePath),
	); err == nil {
		t.Fatal("expected error for corrupt state file")
	}
}

func TestDaemonHandlesTruncationAndOverwrite(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "traces.jsonl")

	initial := daemonTestRecords(2) // TraceIDs 1, 2
	writeTestLog(t, logPath, initial)

	collector := &mockCollector{}
	d, err := NewDaemon([]string{logPath}, collector, time.Second, 10)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("initial collect: %v", err)
	}

	// Truncate in place to smaller size and write 1 new record.
	if err := os.Truncate(logPath, 0); err != nil {
		t.Fatalf("truncate log: %v", err)
	}
	writeTestLog(t, logPath, []recording.SpanRecord{{
		TraceID:   10,
		SpanID:    100,
		Name:      "after-short-truncate",
		StartTime: time.Now(),
		EndTime:   time.Now().Add(time.Millisecond),
	}})

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("collect after short truncate: %v", err)
	}

	// Now truncate and immediately overwrite with MORE records than previous offset,
	// exercising anchor-hash mismatch detection even when size >= offset.
	if err := os.Truncate(logPath, 0); err != nil {
		t.Fatalf("truncate log before overwrite: %v", err)
	}
	writeTestLog(t, logPath, []recording.SpanRecord{
		{TraceID: 20, SpanID: 200, Name: "overwrite-1", StartTime: time.Now(), EndTime: time.Now()},
		{TraceID: 21, SpanID: 201, Name: "overwrite-2", StartTime: time.Now(), EndTime: time.Now()},
		{TraceID: 22, SpanID: 202, Name: "overwrite-3", StartTime: time.Now(), EndTime: time.Now()},
	})

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("collect after larger overwrite: %v", err)
	}

	ids := collectTraceIDs(collector.batches)
	want := []uint64{1, 2, 10, 20, 21, 22}
	if len(ids) != len(want) {
		t.Fatalf("collected trace IDs = %v, want %v", ids, want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("collected trace IDs = %v, want %v", ids, want)
		}
	}
}

func TestDaemonHandlesFileReplacement(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "traces.jsonl")
	writeTestLog(t, logPath, daemonTestRecords(2))

	collector := &mockCollector{}
	d, err := NewDaemon([]string{logPath}, collector, time.Second, 10)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("initial collect: %v", err)
	}

	// Replace file with a brand-new inode containing only 1 record (smaller or larger).
	if err := os.Remove(logPath); err != nil {
		t.Fatalf("remove log: %v", err)
	}
	writeTestLog(t, logPath, []recording.SpanRecord{
		{TraceID: 50, SpanID: 500, Name: "replaced-1", StartTime: time.Now(), EndTime: time.Now()},
		{TraceID: 51, SpanID: 501, Name: "replaced-2", StartTime: time.Now(), EndTime: time.Now()},
		{TraceID: 52, SpanID: 502, Name: "replaced-3", StartTime: time.Now(), EndTime: time.Now()},
	})

	if err := d.collectOnce(context.Background()); err != nil {
		t.Fatalf("collect after replacement: %v", err)
	}

	ids := collectTraceIDs(collector.batches)
	want := []uint64{1, 2, 50, 51, 52}
	if len(ids) != len(want) {
		t.Fatalf("collected trace IDs = %v, want %v", ids, want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("collected trace IDs = %v, want %v", ids, want)
		}
	}
}

func TestDaemonHandlesRenamedFileWithoutLosingUnreadRecords(t *testing.T) {
	t.Run("exact path watch drains rotated sibling", func(t *testing.T) {
		dir := t.TempDir()
		logPath := filepath.Join(dir, "traces.jsonl")
		rotatedPath := filepath.Join(dir, "traces.jsonl.1")
		statePath := filepath.Join(dir, "state.json")

		// Write 2 records; batchSize=1 consumes only record 1.
		writeTestLog(t, logPath, daemonTestRecords(2))

		collector := &mockCollector{}
		d, err := NewDaemon(
			[]string{logPath},
			collector,
			time.Second,
			1,
			WithStateFile(statePath),
		)
		if err != nil {
			t.Fatalf("create daemon: %v", err)
		}

		if err := d.collectOnce(context.Background()); err != nil {
			t.Fatalf("initial collect: %v", err)
		}

		// Append record 3, then rename logPath -> rotatedPath and create new logPath with record 4.
		appendTestLog(t, logPath, []recording.SpanRecord{
			{TraceID: 3, SpanID: 102, Name: "unread-tail", StartTime: time.Now(), EndTime: time.Now()},
		})
		if err := os.Rename(logPath, rotatedPath); err != nil {
			t.Fatalf("rename log: %v", err)
		}
		writeTestLog(t, logPath, []recording.SpanRecord{
			{TraceID: 4, SpanID: 103, Name: "new-active", StartTime: time.Now(), EndTime: time.Now()},
		})

		// Collect multiple passes until all batches drain.
		for i := 0; i < 3; i++ {
			if err := d.collectOnce(context.Background()); err != nil {
				t.Fatalf("collect pass %d: %v", i, err)
			}
		}

		ids := collectTraceIDs(collector.batches)
		want := []uint64{1, 2, 4, 3}
		// Ensure every expected trace ID was collected exactly once without losing 2 or 3.
		counts := make(map[uint64]int)
		for _, id := range ids {
			counts[id]++
		}
		for _, w := range want {
			if counts[w] != 1 {
				t.Fatalf("expected trace ID %d once, got counts=%v (ids=%v)", w, counts, ids)
			}
		}
		if len(ids) != len(want) {
			t.Fatalf("expected %d total records, got %v", len(want), ids)
		}
	})

	t.Run("glob watch retains offset across rename without re-reading", func(t *testing.T) {
		dir := t.TempDir()
		activePath := filepath.Join(dir, "app.jsonl")
		rotatedPath := filepath.Join(dir, "app-1.jsonl")
		pattern := filepath.Join(dir, "*.jsonl")

		writeTestLog(t, activePath, daemonTestRecords(2))

		collector := &mockCollector{}
		d, err := NewDaemon([]string{pattern}, collector, time.Second, 1)
		if err != nil {
			t.Fatalf("create daemon: %v", err)
		}

		if err := d.collectOnce(context.Background()); err != nil {
			t.Fatalf("initial collect: %v", err)
		}

		appendTestLog(t, activePath, []recording.SpanRecord{
			{TraceID: 3, SpanID: 102, Name: "unread-tail", StartTime: time.Now(), EndTime: time.Now()},
		})
		if err := os.Rename(activePath, rotatedPath); err != nil {
			t.Fatalf("rename log: %v", err)
		}
		writeTestLog(t, activePath, []recording.SpanRecord{
			{TraceID: 4, SpanID: 103, Name: "new-active", StartTime: time.Now(), EndTime: time.Now()},
		})

		for i := 0; i < 3; i++ {
			if err := d.collectOnce(context.Background()); err != nil {
				t.Fatalf("collect pass %d: %v", i, err)
			}
		}

		ids := collectTraceIDs(collector.batches)
		counts := make(map[uint64]int)
		for _, id := range ids {
			counts[id]++
		}
		for _, w := range []uint64{1, 2, 3, 4} {
			if counts[w] != 1 {
				t.Fatalf("expected trace ID %d once, got counts=%v (ids=%v)", w, counts, ids)
			}
		}
		if len(ids) != 4 {
			t.Fatalf("expected 4 total records, got %v", ids)
		}
	})
}
