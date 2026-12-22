// this reads the application's local JSONL span logs -> forwards batches to the collector ->
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/dexisback/dappper/internal/dapper/daemon"
	"github.com/dexisback/dappper/internal/dapper/recording"
)

type HTTPCollector struct {
	endpoint string
	client   *http.Client
}

// http adapter implementing daemon.Collector
func (c *HTTPCollector) Collect(ctx context.Context, records []recording.SpanRecord) error {

	var body bytes.Buffer

	if err := json.NewEncoder(&body).Encode(records); err != nil {
		return fmt.Errorf("encode span batch: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, &body)
	if err != nil {
		return fmt.Errorf("create collection request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("send span batch: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("collector returned HTTP %d", resp.StatusCode)
	}

	return nil
}
func main() {

	//config everything
	collectorURL := os.Getenv("COLLECTOR_URL")
	if collectorURL == "" {
		collectorURL = "http://localhost:8081/collect"
	}

	logPathsEnv := os.Getenv("DAPPER_LOG_PATHS")
	if logPathsEnv == "" {
		logPathsEnv = "data/traces/*.jsonl"
	}

	var logPaths []string

	for _, pattern := range strings.Split(logPathsEnv, ",") {
		matches, err := filepath.Glob(strings.TrimSpace(pattern))
		if err != nil {
			log.Fatalf("invalid log path pattern: %v", err)
		}
		logPaths = append(logPaths, matches...)
	}

	if len(logPaths) == 0 {
		log.Fatal("no log files found; configure DAPPER_LOG_PATHS")
	}

	pollInterval := time.Second //polling interval
	if value := os.Getenv("POLL_INTERVAL"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			log.Fatal("POLL_INTERVAL must be a positive duration")
		}
		pollInterval = parsed
	}

	batchSize := 100
	if value := os.Getenv("BATCH_SIZE"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			log.Fatal("BATCH_SIZE must be a positive integer")
		}
		batchSize = parsed
	}

	httpCollector := &HTTPCollector{ //http client that talks w the collector
		endpoint: collectorURL,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}

	//daemon init  (this daemon alr exists)
	d, err := daemon.NewDaemon(
		logPaths,
		httpCollector,
		pollInterval,
		batchSize,
	)
	if err != nil {
		log.Fatalf("initialize daemon: %v", err)
	}

	//graceful
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	log.Printf("Dapper daemon started; watching %d log files", len(logPaths))
	log.Printf("Forwarding batches to %s", collectorURL)

	if err := d.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("daemon stopped: %v", err)
	}

	log.Println("Dapper daemon stopped")
}

//NOTE: This binary connects the existing daemon to the collector's HTTP endpoint. The daemon itself remains responsible for reading JSONL records, batching them, retrying failed deliveries, and advancing file offsets only after successful collection.
