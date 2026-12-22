package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath" // NEW: Create parent directories for the local trace log.
	"strconv"
	"syscall"
	"time"

	// NEW: Wire the gateway handler, Dapper runtime, and asynchronous trace writer.
	"github.com/dexisback/dappper/internal/app/gateway"
	"github.com/dexisback/dappper/internal/dapper/recording"
	dapperRuntime "github.com/dexisback/dappper/internal/dapper/runtime"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	//read gateway configuration

	addr := getEnv("HTTP_ADDR", ":8080")
	sampleRate := getFloatEnv("TRACE_SAMPLE_RATE", 1.0)
	// NEW: Configure the local JSONL span log path for dapperd pickup.
	traceLogPath := getEnv("TRACE_LOG_PATH", "data/traces/gateway.jsonl")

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
			log.Printf("gateway record span: %v", err)
		}
	}

	//initialise the dapper runtime
	sampler, err := dapperRuntime.NewSampler(sampleRate)
	if err != nil {
		return err
	}

	tracer, err := dapperRuntime.NewTracer(sampler)
	if err != nil {
		return err
	}

	// CHANGED: Construct the gateway handler with single return value and recording callback.
	handler := gateway.NewHandler(tracer, onSpan)

	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	//run the http server independently
	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("gateway listening on %s", addr)
		serverErrors <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext( //graceful , wait for an OS signal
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
		log.Println("shutting down gateway")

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
			log.Printf("gateway server error: %v", err)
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

func getFloatEnv(key string, fallback float64) float64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}

	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}

	return parsed
}
