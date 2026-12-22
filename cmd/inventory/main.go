package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	inventoryApp "github.com/dexisback/dappper/internal/app/inventory"
	dapperRuntime "github.com/dexisback/dappper/internal/dapper/runtime"
)

func main() {
	addr := getEnv("HTTP_ADDR", ":8085")

	sampler, err := dapperRuntime.NewSampler(1.0)
	if err != nil {
		log.Fatal(err)
	}

	tracer, err := dapperRuntime.NewTracer(sampler)
	if err != nil {
		log.Fatal(err)
	}

	handler, err := inventoryApp.NewHandler(tracer)
	if err != nil {
		log.Fatal(err)
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("inventory service listening on %s", addr)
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
			log.Fatal(err)
		}
	case <-ctx.Done():
		log.Println("shutting down inventory service")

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
			log.Printf("inventory server error: %v", err)
		}
	}
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
