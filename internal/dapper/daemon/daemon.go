package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

//job -- to collect locally recorded span records and forward them to the central collector

type Collector interface {
	Collect(ctx context.Context, records []recording.SpanRecord) error
}

type Daemon struct {
	logPaths     []string
	collector    Collector
	pollInterval time.Duration
	batchSize    int

	offsets map[string]int64 //tracks how far we've reached in each local log
}

// configure the daemon
func NewDaemon(logPaths []string, collector Collector, pollInterval time.Duration, batchSize int) (*Daemon, error) {
	if len(logPaths) == 0 {
		return nil, errors.New("at least one log path is required")
	}

	if collector == nil {
		return nil, errors.New("collector cannot be nil")
	}

	if pollInterval <= 0 {
		return nil, errors.New("poll interval must be greater than zero")
	}

	if batchSize <= 0 {
		return nil, errors.New("batch size must be greater than zero")
	}

	return &Daemon{
		logPaths:     logPaths,
		collector:    collector,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		offsets:      make(map[string]int64),
	}, nil
}

// continously poll the local logs until its context is cancelled
func (d *Daemon) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	if err := d.collectOnce(ctx); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-ticker.C:
			if err := d.collectOnce(ctx); err != nil {
				return err
			}
		}
	}
}

// reads and forwards available log records from each log file
func (d *Daemon) collectOnce(ctx context.Context) error {
	for _, path := range d.logPaths {
		records, nextOffset, err := d.readBatch(path)
		if err != nil {
			return fmt.Errorf("read trace log %q: %w", path, err)
		}

		if len(records) == 0 {
			continue
		}

		if err := d.collector.Collect(ctx, records); err != nil {
			return fmt.Errorf("forward records from %q: %w", path, err)
		}

		d.offsets[path] = nextOffset //only increase offset after successful delivery
	}

	return nil
}

// reads up to the configured number of complete JSONL records
func (d *Daemon) readBatch(path string) ([]recording.SpanRecord, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, d.offsets[path], err
	}
	defer file.Close()

	offset := d.offsets[path]

	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return nil, offset, err
	}

	reader := bufio.NewReader(file)

	records := make([]recording.SpanRecord, 0, d.batchSize)
	nextOffset := offset

	for len(records) < d.batchSize {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			break //we only consume complete lins. any incomplete trailing record will be read again on the next poll
		}

		if err != nil {
			return nil, offset, err
		}

		var record recording.SpanRecord

		if err := json.Unmarshal(line, &record); err != nil {
			return nil, offset, fmt.Errorf("decode record: %w", err)
		}

		records = append(records, record)
		nextOffset += int64(len(line))
	}

	return records, nextOffset, nil
}

//TODO 🥰🥰🥰🥰: 1: offset persistence : offsets currently live in memory, restarting the daemon causes it to re-read logs
//2: log rotation : truncation and rotation arent handled yet
//3: delivery semantics: a collector may recieve a batch but fail before acking it. we need idempotency and more safeguards
//4: error recovery: we needa implement retry/backoff
