# Dapper

A Go implementation of Google's Dapper distributed tracing system, paired with a five-service product search application. The search stack handles fuzzy catalog queries, caching, and concurrent inventory lookups, while Dapper traces requests across process boundaries, buffers spans to local logs, and ships them to SQLite for querying and visualization.

## Search application

Requests enter through `gateway`, which routes queries to `search`. `search` checks `cache` first, falls back to `catalog` on a miss or cache outage, fetches stock counts from `inventory` concurrently per matching product, writes the aggregated slice back to `cache`, and returns JSON. Catalog matching scores queries with Levenshtein edit distance (`maxEditDistance = 5`) across both full product names and whitespace-delimited tokens, while inventory failures leave `quantity` as `null` and keep the rest of the response intact.

<img width="892" height="597" alt="image" src="https://github.com/user-attachments/assets/e6d654b3-37f9-4ec9-a693-3b20cc48e4a1" />

| Service | Binary | Default `HTTP_ADDR` | Role |
| :--- | :--- | :--- | :--- |
| Gateway | `cmd/gateway` | `:8080` | Edge `GET /search?q=...`, starts root spans on untraced requests |
| Search | `cmd/search` | `:8082` | Orchestrates `cache`, `catalog`, and concurrent `inventory` RPCs |
| Cache | `cmd/cache` | `:8083` | In-memory JSON cache (`GET /cache/{key}`, `PUT /cache/{key}`) |
| Catalog | `cmd/catalog` | `:8084` | Fuzzy product search (`GET /products/search?q=...`) |
| Inventory | `cmd/inventory` | `:8085` | Product stock lookup (`GET /inventory/{productID}`) |

## Dapper tracing pipeline

<img width="622" height="858" alt="image" src="https://github.com/user-attachments/assets/0ba49531-d4e0-4e68-9a1b-b59c5cfb1e16" />

### Instrumentation and context propagation

Outgoing calls use `instrumentation.TracingTransport` (`http.RoundTripper`), which creates a child span, records `Client Send` and `Client Recv`, and injects `X-Dapper-TraceID`, `X-Dapper-SpanID`, and `X-Dapper-Sampled` headers. Incoming requests pass through `instrumentation.TracingMiddleware`, which extracts those headers, attaches the trace context to `context.Context`, and records `Server Recv` and `Server Send` against the same `TraceID` and `SpanID`. Both processes emit independent partial span records that `depot.SQLiteDepot` merges on `(trace_id, span_id)` while deduplicating annotations.

Untraced requests hitting `gateway` start a root span via `Tracer.StartRootSpan`, using `TRACE_SAMPLE_RATE` (`runtime.Sampler`) to decide whether the trace is sampled. Downstream services preserve that sampling decision.

### Local recording and daemon

Each of the five application processes runs an asynchronous `recording.Writer` backed by a buffered channel and appends sampled spans as JSONL to `data/traces/<service>.jsonl` (`TRACE_LOG_PATH`). On `SIGINT` or `SIGTERM`, each process shuts down its HTTP server before closing the writer so in-flight spans drain to disk.

`cmd/dapperd` polls `DAPPER_LOG_PATHS` (default `data/traces/*.jsonl`) and forwards batches to `collector` (`COLLECTOR_URL`, default `http://localhost:8081/collect`):

- Retries temporary collector and filesystem errors with exponential backoff.
- Attaches a deterministic SHA-256 delivery key (`WithDeliveryKey`) per batch; `daemon.IdempotentCollector` wraps any `Collector` to deduplicate retried deliveries.
- Persists byte offsets, file identities (`dev:ino`), head/tail content anchors, and recent delivery keys when configured with `WithStateFile`.
- Handles truncation, replacement, and renamed log files without dropping unread tail records (`discoverLogFiles` also expands glob patterns live when glob patterns are passed to `NewDaemon`).

### Collection, storage, and query UI

`cmd/collector` (`:8081`) accepts batches at `POST /collect`. Its sampler (`collector.HashSampler`) converts `TraceID` to 8 bytes and hashes it with FNV-1a so separate batches carrying spans from the same trace always reach the same keep or drop decision (random sampling per batch could keep half a trace and drop the rest). Accepted spans are stored and indexed by UTC nanosecond timestamps in SQLite (`DATABASE_PATH`, default `data/traces/dapper.db`).

`cmd/query` (`:8086`) serves the embedded HTML trace viewer at `/` (`internal/dapper/ui/templates/traces.html`) along with two JSON endpoints backed by `dapi`:

```bash
# Discover traces within a time window
curl "http://localhost:8086/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=50"

# Fetch a full trace reconstructed from flat spans via ParentID
curl http://localhost:8086/api/traces/12345
```

## Running locally

Start the collector, the five application services, the daemon, and the query UI in separate terminals (or background jobs):

```bash
go run ./cmd/collector
go run ./cmd/inventory
go run ./cmd/catalog
go run ./cmd/cache
go run ./cmd/search
go run ./cmd/gateway
go run ./cmd/dapperd
go run ./cmd/query
```

Send a single search or run the concurrent load generator (`cmd/loadgen`, targeting `http://localhost:8080/search` by default):

```bash
curl "http://localhost:8080/search?q=keyboard"
go run ./cmd/loadgen
```

Open `http://localhost:8086` in a browser to inspect recorded traces.

Run the test suite (including the five-service end-to-end test in `integration/distributed_trace_test.go`):

```bash
go test ./...
go test -race ./...
```

## Notes and limitations

- `cmd/dapperd` exits at startup if `DAPPER_LOG_PATHS` (`data/traces/*.jsonl`) matches no files, so start at least one application service first to create its log file.
- `cmd/loadgen` executes a fixed total number of requests (`TOTAL_REQUESTS`, default `100`) across `CONCURRENCY` workers (default `10`); it does not pace traffic at a target requests-per-second rate.
- `config.Load()` in `config/config.go` provides centralized env parsing, while individual `cmd/*` binaries currently read `HTTP_ADDR`, `TRACE_LOG_PATH`, `TRACE_SAMPLE_RATE`, and `DATABASE_PATH` directly from environment variables.
