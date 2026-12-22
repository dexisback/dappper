package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/dexisback/dappper/internal/dapper/collector"
	"github.com/dexisback/dappper/internal/dapper/depot"
)

func main() {
	dbPath := os.Getenv("DATABASE_PATH") //read config
	if dbPath == "" {
		dbPath = "data/traces/dapper.db"
	}

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":8081"
	}

	probability := 1.0
	if value := os.Getenv("COLLECTOR_SAMPLE_RATE"); value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil {
			log.Fatalf("invalid COLLECTOR_SAMPLE_RATE: %v", err)
		}
		probability = parsed
	}

	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil { //ensure db dir exists
		log.Fatalf("create database directory: %v", err)
	}

	db, err := sql.Open("sqlite3", dbPath) //open sqlite
	if err != nil {
		log.Fatalf("open SQLite database: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("connect to SQLite database: %v", err)
	}

	sqliteDepot, err := depot.NewSQLiteDepot(db) //depot init
	if err != nil {
		log.Fatalf("initialize SQLite depot: %v", err)
	}

	sampler, err := collector.NewHashSampler(probability) //configure sampling
	if err != nil {
		log.Fatalf("initialize collection sampler: %v", err)
	}

	spanCollector, err := collector.NewCollector(sampler, sqliteDepot) //build the collector pipeline
	if err != nil {
		log.Fatalf("initialize collector: %v", err)
	}

	handler, err := collector.NewHTTPHandler(spanCollector) //expose the collector over http
	if err != nil {
		log.Fatalf("initialize HTTP handler: %v", err)
	}

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext( //gracefully shutdown
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Dapper collector listening on %s", addr)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("collector HTTP server: %v", err)
		}

	case <-ctx.Done():
		log.Println("shutting down collector")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("collector shutdown: %v", err)
			_ = server.Close()
		}

		<-serverErrors
	}
}
