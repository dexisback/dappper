// NEW: Reusable concurrent HTTP workload runner shared by cmd/loadgen and the Dapper query dashboard.
package loadgen

import (
	"context"
	"encoding/json" // NEW: Count returned search items from JSON array responses.
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxConcurrency     = 64
	maxBoundedRequests = 10000
	maxRecentErrors    = 10
)

// JobConfig configures a single search, bounded load, or sustained workload run.
type JobConfig struct {
	Mode          string
	Queries       []string
	TotalRequests int
	Concurrency   int
	Interval      time.Duration
	Timeout       time.Duration
	Sustained     bool
}

// SingleResult captures the outcome of a one-off search request through Gateway.
type SingleResult struct {
	Query       string  `json:"query"`
	StatusCode  int     `json:"status_code"`
	LatencyMs   float64 `json:"latency_ms"`
	ResultCount int     `json:"result_count,omitempty"`
	BodyPreview string  `json:"body_preview,omitempty"`
	Error       string  `json:"error,omitempty"`
}

// Snapshot holds live or final statistics for a workload job.
type Snapshot struct {
	JobID          uint64    `json:"job_id"`
	Active         bool      `json:"active"`
	Mode           string    `json:"mode"`
	Queries        []string  `json:"queries,omitempty"`
	TargetRequests int       `json:"target_requests"`
	Concurrency    int       `json:"concurrency"`
	IntervalMs     int64     `json:"interval_ms"`
	Sustained      bool      `json:"sustained"`
	Sent           int64     `json:"sent"`
	Succeeded      int64     `json:"succeeded"`
	Failed         int64     `json:"failed"`
	InFlight       int64     `json:"in_flight"`
	ElapsedMs      int64     `json:"elapsed_ms"`
	RPS            float64   `json:"rps"`
	AvgLatencyMs   float64   `json:"avg_latency_ms"`
	LastStatusCode int       `json:"last_status_code,omitempty"`
	LastError      string    `json:"last_error,omitempty"`
	RecentErrors   []string  `json:"recent_errors,omitempty"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	StoppedAt      time.Time `json:"stopped_at,omitempty"`
}

type activeJob struct {
	id         uint64
	cfg        JobConfig
	startedAt  time.Time
	stoppedAt  time.Time
	cancel     context.CancelFunc
	done       chan struct{}
	active     atomic.Bool
	sent       atomic.Int64
	succeeded  atomic.Int64
	failed     atomic.Int64
	inFlight   atomic.Int64
	totalNanos atomic.Int64
	lastStatus atomic.Int64

	errMu        sync.Mutex
	lastError    string
	recentErrors []string
}

// Runner executes controlled HTTP search requests against a fixed baseURL (such as Gateway).
type Runner struct {
	baseURL string
	client  *http.Client

	mu       sync.Mutex
	nextID   uint64
	current  *activeJob
	lastDone Snapshot
}

// NewRunner creates a Runner targeting baseURL.
func NewRunner(baseURL string, client *http.Client) (*Runner, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" {
		return nil, errors.New("base URL cannot be empty")
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid base URL %q", baseURL)
	}

	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	return &Runner{
		baseURL: trimmed,
		client:  client,
	}, nil
}

// ExecuteOnce sends a single search request through baseURL/search?q=...
func (r *Runner) ExecuteOnce(ctx context.Context, query string, timeout time.Duration) (SingleResult, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return SingleResult{}, errors.New("search query cannot be empty")
	}

	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	target := r.targetURL(q)
	start := time.Now()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target, nil)
	if err != nil {
		return SingleResult{Query: q, Error: err.Error()}, err
	}

	resp, err := r.client.Do(req)
	latencyMs := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		return SingleResult{
			Query:     q,
			LatencyMs: latencyMs,
			Error:     err.Error(),
		}, err
	}
	defer resp.Body.Close()

	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return SingleResult{
			Query:      q,
			StatusCode: resp.StatusCode,
			LatencyMs:  latencyMs,
			Error:      readErr.Error(),
		}, readErr
	}

	result := SingleResult{
		Query:      q,
		StatusCode: resp.StatusCode,
		LatencyMs:  latencyMs,
	}

	if len(bodyBytes) > 0 {
		var items []json.RawMessage
		if json.Unmarshal(bodyBytes, &items) == nil {
			result.ResultCount = len(items)
		}

		preview := strings.TrimSpace(string(bodyBytes))
		if len(preview) > 240 {
			preview = preview[:240] + "..."
		}
		result.BodyPreview = preview
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Error = fmt.Sprintf("HTTP %d", resp.StatusCode)
		return result, errors.New(result.Error)
	}

	return result, nil
}

// Start launches an asynchronous bounded or sustained workload job.
func (r *Runner) Start(cfg JobConfig) (Snapshot, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return Snapshot{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.current != nil && r.current.active.Load() {
		return Snapshot{}, errors.New("a workload job is already running")
	}

	r.nextID++
	ctx, cancel := context.WithCancel(context.Background())

	job := &activeJob{
		id:        r.nextID,
		cfg:       normalized,
		startedAt: time.Now(),
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	job.active.Store(true)
	r.current = job

	go r.runJob(ctx, job)

	return job.snapshot(), nil
}

// RunBlocking executes a bounded workload synchronously until completion or ctx cancellation.
func (r *Runner) RunBlocking(ctx context.Context, cfg JobConfig) (Snapshot, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return Snapshot{}, err
	}
	if normalized.Sustained {
		return Snapshot{}, errors.New("RunBlocking requires a bounded total_requests count")
	}

	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	job := &activeJob{
		id:        1,
		cfg:       normalized,
		startedAt: time.Now(),
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	job.active.Store(true)
	r.runJob(jobCtx, job)
	return job.snapshot(), nil
}

// Stop cancels the currently running workload job (if any) and waits for workers to exit.
func (r *Runner) Stop() Snapshot {
	r.mu.Lock()
	job := r.current
	r.mu.Unlock()

	if job == nil {
		return r.Status()
	}

	job.cancel()
	<-job.done

	return r.Status()
}

// Status returns the current or most recent workload job snapshot.
func (r *Runner) Status() Snapshot {
	r.mu.Lock()
	job := r.current
	last := r.lastDone
	r.mu.Unlock()

	if job != nil {
		return job.snapshot()
	}
	return last
}

func (r *Runner) targetURL(query string) string {
	return r.baseURL + "/search?q=" + url.QueryEscape(query)
}

func (r *Runner) runJob(ctx context.Context, job *activeJob) {
	defer func() {
		job.active.Store(false)
		r.mu.Lock()
		job.stoppedAt = time.Now()
		r.lastDone = job.snapshot()
		r.mu.Unlock()
		close(job.done)
	}()

	var jobs chan string
	if !job.cfg.Sustained {
		jobs = make(chan string, min(job.cfg.TotalRequests, job.cfg.Concurrency*2))
	}

	var workers sync.WaitGroup
	for i := 0; i < job.cfg.Concurrency; i++ {
		workers.Add(1)
		go func(workerID int) {
			defer workers.Done()

			if job.cfg.Sustained {
				idx := workerID
				for ctx.Err() == nil {
					query := job.cfg.Queries[idx%len(job.cfg.Queries)]
					idx += job.cfg.Concurrency
					r.runOneRequest(ctx, job, query)
					if job.cfg.Interval > 0 && !sleepWithContext(ctx, job.cfg.Interval) {
						return
					}
				}
				return
			}

			for query := range jobs {
				if ctx.Err() != nil {
					return
				}
				r.runOneRequest(ctx, job, query)
				if job.cfg.Interval > 0 && !sleepWithContext(ctx, job.cfg.Interval) {
					return
				}
			}
		}(i)
	}

	if !job.cfg.Sustained {
	dispatchLoop:
		for i := 0; i < job.cfg.TotalRequests; i++ {
			query := job.cfg.Queries[i%len(job.cfg.Queries)]
			select {
			case <-ctx.Done():
				break dispatchLoop
			case jobs <- query:
			}
		}
		close(jobs)
	}

	workers.Wait()
}

func (r *Runner) runOneRequest(ctx context.Context, job *activeJob, query string) {
	job.sent.Add(1)
	job.inFlight.Add(1)
	defer job.inFlight.Add(-1)

	reqCtx, cancel := context.WithTimeout(ctx, job.cfg.Timeout)
	defer cancel()

	start := time.Now()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, r.targetURL(query), nil)
	if err != nil {
		job.failed.Add(1)
		job.recordError(err.Error())
		return
	}

	resp, err := r.client.Do(req)
	job.totalNanos.Add(time.Since(start).Nanoseconds())

	if err != nil {
		job.failed.Add(1)
		job.recordError(err.Error())
		return
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	job.lastStatus.Store(int64(resp.StatusCode))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		job.succeeded.Add(1)
		return
	}

	job.failed.Add(1)
	job.recordError(fmt.Sprintf("HTTP %d for query %q", resp.StatusCode, query))
}

func (j *activeJob) recordError(msg string) {
	j.errMu.Lock()
	defer j.errMu.Unlock()

	j.lastError = msg
	j.recentErrors = append(j.recentErrors, msg)
	if len(j.recentErrors) > maxRecentErrors {
		j.recentErrors = append([]string(nil), j.recentErrors[len(j.recentErrors)-maxRecentErrors:]...)
	}
}

func (j *activeJob) snapshot() Snapshot {
	isActive := j.active.Load()
	end := time.Now()
	if !isActive && !j.stoppedAt.IsZero() {
		end = j.stoppedAt
	}

	elapsed := end.Sub(j.startedAt)
	if elapsed < 0 {
		elapsed = 0
	}

	sent := j.sent.Load()
	succeeded := j.succeeded.Load()
	failed := j.failed.Load()
	completed := succeeded + failed

	var avgLatencyMs float64
	if completed > 0 {
		avgLatencyMs = float64(j.totalNanos.Load()) / float64(completed) / 1e6
	}

	var rps float64
	if elapsed > 0 && completed > 0 {
		rps = float64(completed) / elapsed.Seconds()
	}

	j.errMu.Lock()
	lastErr := j.lastError
	recentErrs := append([]string(nil), j.recentErrors...)
	j.errMu.Unlock()

	return Snapshot{
		JobID:          j.id,
		Active:         isActive,
		Mode:           j.cfg.Mode,
		Queries:        append([]string(nil), j.cfg.Queries...),
		TargetRequests: j.cfg.TotalRequests,
		Concurrency:    j.cfg.Concurrency,
		IntervalMs:     j.cfg.Interval.Milliseconds(),
		Sustained:      j.cfg.Sustained,
		Sent:           sent,
		Succeeded:      succeeded,
		Failed:         failed,
		InFlight:       j.inFlight.Load(),
		ElapsedMs:      elapsed.Milliseconds(),
		RPS:            rps,
		AvgLatencyMs:   avgLatencyMs,
		LastStatusCode: int(j.lastStatus.Load()),
		LastError:      lastErr,
		RecentErrors:   recentErrs,
		StartedAt:      j.startedAt,
		StoppedAt:      j.stoppedAt,
	}
}

func normalizeConfig(cfg JobConfig) (JobConfig, error) {
	cleanedQueries := make([]string, 0, len(cfg.Queries))
	for _, q := range cfg.Queries {
		trimmed := strings.TrimSpace(q)
		if trimmed != "" {
			cleanedQueries = append(cleanedQueries, trimmed)
		}
	}
	if len(cleanedQueries) == 0 {
		return JobConfig{}, errors.New("at least one non-empty search query is required")
	}

	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > maxConcurrency {
		return JobConfig{}, fmt.Errorf("concurrency must not exceed %d", maxConcurrency)
	}

	if !cfg.Sustained {
		if cfg.TotalRequests <= 0 {
			return JobConfig{}, errors.New("total_requests must be greater than zero for bounded workloads")
		}
		if cfg.TotalRequests > maxBoundedRequests {
			return JobConfig{}, fmt.Errorf("total_requests must not exceed %d", maxBoundedRequests)
		}
	} else {
		cfg.TotalRequests = 0
	}

	if cfg.Interval < 0 {
		return JobConfig{}, errors.New("interval cannot be negative")
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	mode := strings.TrimSpace(cfg.Mode)
	if mode == "" {
		if cfg.Sustained {
			mode = "sustained"
		} else {
			mode = "bounded"
		}
	}

	return JobConfig{
		Mode:          mode,
		Queries:       cleanedQueries,
		TotalRequests: cfg.TotalRequests,
		Concurrency:   concurrency,
		Interval:      cfg.Interval,
		Timeout:       timeout,
		Sustained:     cfg.Sustained,
	}, nil
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
