//this starts the cache service as an independent process. exposes the existing cache server over http

package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath" // NEW: Create parent directories for the local trace log.
	"syscall"
	"time"

	cacheApp "github.com/dexisback/dappper/internal/app/cache"
	// NEW: Wire the asynchronous trace recording writer.
	"github.com/dexisback/dappper/internal/dapper/recording"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	addr := getEnv("HTTP_ADDR", ":8083")
	// REMOVED: sampleRate/tracer setup (undefined getFloatEnv; cache only performs server middleware tracing).
	// NEW: Configure the local JSONL span log path for dapperd pickup.
	traceLogPath := getEnv("TRACE_LOG_PATH", "data/traces/cache.jsonl")

	// NEW: Create and open the asynchronous span recording writer.
	if err := os.MkdirAll(filepath.Dir(traceLogPath), 0755); err != nil {
		return err
	}
	logFile, err := os.OpenFile(traceLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer logFile.Close()

	writer, err := recording.NewWriter(logFile, 256)
	if err != nil {
		return err
	}
	defer writer.Close()

	onSpan := func(span *trace.Span) {
		if err := writer.WriteSpan(span); err != nil {
			log.Printf("cache record span: %v", err)
		}
	}

	// CHANGED: Construct the cache server with NewServer(onSpan).Handler() to match internal/app/cache.
	handler := cacheApp.NewServer(onSpan).Handler()

	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("cache service listening on %s", addr)
		serverErrors <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	select {
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			return err
		}
	case <-ctx.Done():
		log.Println("shutting down cache service")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown failed: %v", err)
			if err := server.Close(); err != nil {
				log.Printf("server close failed: %v", err)
			}
		}

		if err := <-serverErrors; err != nil && err != http.ErrServerClosed {
			log.Printf("cache server error: %v", err)
		}
	}

	return nil
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
