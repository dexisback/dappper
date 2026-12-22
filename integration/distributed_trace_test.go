// NEW: End-to-end distributed tracing integration test across all five services and the Dapper pipeline.
package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/dexisback/dappper/internal/app/cache"
	"github.com/dexisback/dappper/internal/app/catalog"
	"github.com/dexisback/dappper/internal/app/gateway"
	"github.com/dexisback/dappper/internal/app/inventory"
	"github.com/dexisback/dappper/internal/app/search"
	"github.com/dexisback/dappper/internal/dapper/collector"
	"github.com/dexisback/dappper/internal/dapper/daemon"
	"github.com/dexisback/dappper/internal/dapper/dapi"
	"github.com/dexisback/dappper/internal/dapper/depot"
	"github.com/dexisback/dappper/internal/dapper/recording"
	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func openTestRecorder(t *testing.T, logPath string) (*recording.Writer, func(*trace.Span)) {
	t.Helper()

	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open trace log %s: %v", logPath, err)
	}
	t.Cleanup(func() {
		_ = file.Close()
	})

	writer, err := recording.NewWriter(file, 64)
	if err != nil {
		t.Fatalf("create recording writer %s: %v", logPath, err)
	}

	callback := func(span *trace.Span) {
		if err := writer.WriteSpan(span); err != nil {
			t.Errorf("record span to %s: %v", logPath, err)
		}
	}

	return writer, callback
}

func newTestTracer(t *testing.T, probability float64) *dapperruntime.Tracer {
	t.Helper()

	sampler, err := dapperruntime.NewSampler(probability)
	if err != nil {
		t.Fatalf("create sampler: %v", err)
	}
	tracer, err := dapperruntime.NewTracer(sampler)
	if err != nil {
		t.Fatalf("create tracer: %v", err)
	}
	return tracer
}

func TestDistributedTraceAcrossAllServices(t *testing.T) {
	traceDir := t.TempDir()

	invWriter, invOnSpan := openTestRecorder(t, filepath.Join(traceDir, "inventory.jsonl"))
	catWriter, catOnSpan := openTestRecorder(t, filepath.Join(traceDir, "catalog.jsonl"))
	cacheWriter, cacheOnSpan := openTestRecorder(t, filepath.Join(traceDir, "cache.jsonl"))
	searchWriter, searchOnSpan := openTestRecorder(t, filepath.Join(traceDir, "search.jsonl"))
	gwWriter, gwOnSpan := openTestRecorder(t, filepath.Join(traceDir, "gateway.jsonl"))

	invSrv := httptest.NewServer(inventory.NewServer(invOnSpan).Handler())
	defer invSrv.Close()

	catSrv := httptest.NewServer(catalog.NewServer(catOnSpan).Handler())
	defer catSrv.Close()

	cacheSrv := httptest.NewServer(cache.NewServer(cacheOnSpan).Handler())
	defer cacheSrv.Close()

	t.Setenv("INVENTORY_URL", invSrv.URL)
	t.Setenv("CATALOG_URL", catSrv.URL)
	t.Setenv("CACHE_URL", cacheSrv.URL)

	searchSrv := httptest.NewServer(search.NewHandler(newTestTracer(t, 1.0), searchOnSpan))
	defer searchSrv.Close()

	t.Setenv("SEARCH_URL", searchSrv.URL)

	gwSrv := httptest.NewServer(gateway.NewHandler(newTestTracer(t, 1.0), gwOnSpan))
	defer gwSrv.Close()

	// Send an untraced client request to Gateway (edge root span + downstream propagation).
	resp, err := http.Get(gwSrv.URL + "/search?q=keyboard")
	if err != nil {
		t.Fatalf("gateway request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	var results []search.SearchResult
	if err := json.NewDecoder(resp.Body).Decode(&results); err != nil {
		t.Fatalf("decode gateway response: %v", err)
	}
	if len(results) == 0 || results[0].ID != "P001" || results[0].Quantity == nil || *results[0].Quantity != 24 {
		t.Fatalf("unexpected search results: %+v", results)
	}

	// Shut down HTTP servers before closing recording writers so all server callbacks complete.
	gwSrv.Close()
	searchSrv.Close()
	cacheSrv.Close()
	catSrv.Close()
	invSrv.Close()

	for _, w := range []*recording.Writer{gwWriter, searchWriter, cacheWriter, catWriter, invWriter} {
		if err := w.Close(); err != nil {
			t.Fatalf("close recording writer: %v", err)
		}
	}

	// Forward all local logs via daemon -> collector -> SQLiteDepot -> QueryService.
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	sqliteDepot, err := depot.NewSQLiteDepot(db)
	if err != nil {
		t.Fatalf("create depot: %v", err)
	}
	hashSampler, err := collector.NewHashSampler(1.0)
	if err != nil {
		t.Fatalf("create collector sampler: %v", err)
	}
	coll, err := collector.NewCollector(hashSampler, sqliteDepot)
	if err != nil {
		t.Fatalf("create collector: %v", err)
	}

	logGlob := filepath.Join(traceDir, "*.jsonl")
	d, err := daemon.NewDaemon([]string{logGlob}, coll, time.Millisecond, 100)
	if err != nil {
		t.Fatalf("create daemon: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Drain until daemon collects all batches across the 5 log files.
	runDone := make(chan error, 1)
	go func() {
		runDone <- d.Run(ctx)
	}()

	indexSvc, err := dapi.NewIndexService(sqliteDepot)
	if err != nil {
		t.Fatalf("create index service: %v", err)
	}
	querySvc, err := dapi.NewQueryService(sqliteDepot)
	if err != nil {
		t.Fatalf("create query service: %v", err)
	}

	var summaries []dapi.TraceSummary
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		summaries, err = indexSvc.FindTraces(context.Background(), time.Now().Add(-time.Minute), time.Now().Add(time.Minute), 10)
		if err == nil && len(summaries) == 1 && summaries[0].SpanCount >= 6 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-runDone

	if len(summaries) != 1 {
		t.Fatalf("expected 1 distributed trace summary, got %+v", summaries)
	}

	fullTrace, err := querySvc.GetTrace(context.Background(), summaries[0].TraceID)
	if err != nil {
		t.Fatalf("get trace: %v", err)
	}

	var rootCount, mergedRPCCount int
	for _, sp := range fullTrace.Spans {
		if sp.ParentID == nil {
			rootCount++
		}
		if len(sp.Annotations) == 4 {
			// Merged client (Send+Recv) + server (Recv+Send) annotations on the same span.
			mergedRPCCount++
		}
	}

	if rootCount != 1 {
		t.Fatalf("expected 1 root span, got %d (spans=%d)", rootCount, len(fullTrace.Spans))
	}
	if mergedRPCCount < 5 {
		t.Fatalf("expected at least 5 merged client+server RPC spans (gw->search, cache get, catalog, inventory, cache put), got %d", mergedRPCCount)
	}
}
