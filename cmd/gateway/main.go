package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	//read gateway configuration

	addr := getEnv("HTTP_ADDR", ":8080")
	sampleRate := getFloatEnv("TRACE_SAMPLE_RATE", 1.0)

	//initialise the dapper runtime
	sampler, err := dapperRuntime.NewSampler(sampleRate)
	if err != nil {
		log.Fatal(err)
	}

	tracer, err := dapperRuntime.NewTracer(sampler)
	if err != nil {
		log.Fatal(err)
	}

	// NEW: Construct the gateway handler.
	handler, err := gateway.NewHandler(tracer)
	if err != nil {
		log.Fatal(err)
	}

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
			log.Fatal(err)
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
