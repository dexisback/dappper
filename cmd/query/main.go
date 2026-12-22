package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv" // NEW: Parse sampling probabilities for /api/config metadata.
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/dexisback/dappper/internal/dapper/dapi"
	"github.com/dexisback/dappper/internal/dapper/depot"
	"github.com/dexisback/dappper/internal/dapper/ui"
)

func main() {
	if err := run(); err != nil {
		log.Printf("query service failed: %v", err)
		os.Exit(1)
	}
}

func run() error {
	dbPath := os.Getenv("DATABASE_PATH")
	if dbPath == "" {
		dbPath = "data/traces/dapper.db"
	}

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		// CHANGED: Bind to loopback 127.0.0.1:8086 by default to keep the dashboard local and avoid Gateway (:8080).
		addr = "127.0.0.1:8086"
	}

	// NEW: Read configured service endpoints and sampling rates surfaced on /api/config.
	gatewayURL := envOrDefault("GATEWAY_URL", "http://localhost:8080")
	runtimeRate := floatEnv("TRACE_SAMPLE_RATE", floatEnv("RUNTIME_SAMPLING_PROBABILITY", 1.0))
	collectionRate := floatEnv("COLLECTOR_SAMPLE_RATE", floatEnv("COLLECTION_SAMPLING_PROBABILITY", 1.0))

	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil { //ensure the db actually exists
		return fmt.Errorf("create database directory: %w", err)
	}

	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return fmt.Errorf("open SQLite database: %w", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelPing()

	if err := db.PingContext(pingCtx); err != nil {
		return fmt.Errorf("connect to SQLite database: %w", err)
	}

	sqliteDepot, err := depot.NewSQLiteDepot(db)
	if err != nil {
		return fmt.Errorf("initialize SQLite depot: %w", err)
	}

	queryService, err := dapi.NewQueryService(sqliteDepot)
	if err != nil {
		return fmt.Errorf("initialize query service: %w", err)
	}

	indexService, err := dapi.NewIndexService(sqliteDepot)
	if err != nil {
		return fmt.Errorf("initialize index service: %w", err)
	}

	// CHANGED: Wire local Gateway URL and system metadata into the UI handler.
	handler, err := ui.NewHandler(
		queryService,
		indexService,
		ui.WithGatewayURL(gatewayURL),
		ui.WithSystemConfig(ui.SystemConfig{
			QueryAddr:            addr,
			GatewayURL:           gatewayURL,
			CollectorURL:         envOrDefault("COLLECTOR_URL", "http://localhost:8081"),
			SearchURL:            envOrDefault("SEARCH_URL", "http://localhost:8082"),
			CacheURL:             envOrDefault("CACHE_URL", "http://localhost:8083"),
			CatalogURL:           envOrDefault("CATALOG_URL", "http://localhost:8084"),
			InventoryURL:         envOrDefault("INVENTORY_URL", "http://localhost:8085"),
			TraceDir:             envOrDefault("TRACE_DIR", "data/traces"),
			DatabasePath:         dbPath,
			RuntimeSampleRate:    runtimeRate,
			CollectionSampleRate: collectionRate,
		}),
	)
	if err != nil {
		return fmt.Errorf("initialize UI handler: %w", err)
	}
	defer handler.Close() // NEW: Stop any running workload job on shutdown.

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Dapper query service listening on %s", addr)
		serverErrors <- server.ListenAndServe()
	}()

	select { //either handle the server failure or gracefully shut down
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server: %w", err)
		}

	case <-ctx.Done():
		log.Println("shutting down query service")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown HTTP server: %w", err)
		}

		if err := <-serverErrors; !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server shutdown: %w", err)
		}
	}

	return nil
}

// NEW: envOrDefault reads an environment variable with a fallback.
func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// NEW: floatEnv parses a floating-point environment variable for configuration display.
func floatEnv(key string, fallback float64) float64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
