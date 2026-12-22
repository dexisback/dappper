package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings" // NEW: Derive base gateway URL cleanly when TARGET_URL is overridden.
	"time"

	"github.com/dexisback/dappper/internal/app/loadgen" // NEW: Reuse the shared workload runner.
)

//generates concurrent HTTP requests for our app

//supports configurable target url, configurable concurrency, configurable total requests count , request timeout, successful error count and average latency

func main() {

	query := getEnv("SEARCH_QUERY", "keyboard")
	targetURL := getEnv("TARGET_URL", "http://localhost:8080/search?q="+url.QueryEscape(query))

	concurrency := getIntEnv("CONCURRENCY", 10)
	totalRequests := getIntEnv("TOTAL_REQUESTS", 100)
	timeout := getDurationEnv("REQUEST_TIMEOUT", 5*time.Second)

	if concurrency <= 0 || totalRequests <= 0 {
		log.Fatal("CONCURRENCY and TOTAL_REQUESTS must be greater than zero")
	}

	// CHANGED: Reuse internal/app/loadgen instead of duplicating the worker pool and atomic stats.
	baseURL := "http://localhost:8080"
	if parsed, err := url.Parse(targetURL); err == nil && parsed.Scheme != "" && parsed.Host != "" {
		basePath := strings.TrimSuffix(parsed.Path, "/search")
		baseURL = parsed.Scheme + "://" + parsed.Host + strings.TrimRight(basePath, "/")
		if q := parsed.Query().Get("q"); q != "" {
			query = q
		}
	}

	runner, err := loadgen.NewRunner(baseURL, &http.Client{Timeout: timeout})
	if err != nil {
		log.Fatalf("initialize loadgen runner: %v", err)
	}

	snapshot, err := runner.RunBlocking(context.Background(), loadgen.JobConfig{
		Mode:          "cli",
		Queries:       []string{query},
		TotalRequests: totalRequests,
		Concurrency:   concurrency,
		Timeout:       timeout,
	})
	if err != nil {
		log.Fatalf("run loadgen: %v", err)
	}

	elapsed := time.Duration(snapshot.ElapsedMs) * time.Millisecond
	averageLatency := time.Duration(snapshot.AvgLatencyMs * float64(time.Millisecond))

	//print the kundli
	fmt.Println("\n--- Load Test Results ---")
	fmt.Printf("Target:          %s\n", targetURL)
	fmt.Printf("Total requests:  %d\n", totalRequests)
	fmt.Printf("Concurrency:     %d\n", concurrency)
	fmt.Printf("Successful:      %d\n", snapshot.Succeeded)
	fmt.Printf("Failed:          %d\n", snapshot.Failed)
	fmt.Printf("Total duration:  %s\n", elapsed)
	fmt.Printf("Average latency: %s\n", averageLatency)
	fmt.Printf("Throughput:      %.2f requests/sec\n", snapshot.RPS)
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getIntEnv(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}

	return parsed
}

func getDurationEnv(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}

	return parsed
}
