package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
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

	client := &http.Client{ //shared http client reuses connections across workers
		Timeout: timeout,
	}

	var ( //shared counters across concurrent workers (atomic)
		successes atomic.Int64
		failures  atomic.Int64
		totalTime atomic.Int64
	)

	jobs := make(chan struct{}) //each worker processes a portion of the total requests
	var workers sync.WaitGroup

	start := time.Now()

	for i := 0; i < concurrency; i++ {
		workers.Add(1)

		go func() {
			defer workers.Done()

			for range jobs {
				requestStart := time.Now()

				req, err := http.NewRequestWithContext( //create an independent request for each iteration
					context.Background(),
					http.MethodGet,
					targetURL,
					nil,
				)
				if err != nil {
					failures.Add(1)
					continue
				}

				resp, err := client.Do(req)
				if err != nil {
					failures.Add(1)
					continue
				}

				// drain and close the response body to enable connection reuse.
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				totalTime.Add(time.Since(requestStart).Nanoseconds())

				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					successes.Add(1)
				} else {
					failures.Add(1)
				}
			}
		}()
	}

	//dispatch exactly totalrequest jobs
	for i := 0; i < totalRequests; i++ {
		jobs <- struct{}{}
	}

	close(jobs)
	workers.Wait()

	elapsed := time.Since(start)
	completed := successes.Load() + failures.Load()

	var averageLatency time.Duration
	if completed > 0 {
		averageLatency = time.Duration(totalTime.Load() / completed)
	}

	//print the kundli
	fmt.Println("\n--- Load Test Results ---")
	fmt.Printf("Target:          %s\n", targetURL)
	fmt.Printf("Total requests:  %d\n", totalRequests)
	fmt.Printf("Concurrency:     %d\n", concurrency)
	fmt.Printf("Successful:      %d\n", successes.Load())
	fmt.Printf("Failed:          %d\n", failures.Load())
	fmt.Printf("Total duration:  %s\n", elapsed)
	fmt.Printf("Average latency: %s\n", averageLatency)
	fmt.Printf("Throughput:      %.2f requests/sec\n",
		float64(completed)/elapsed.Seconds())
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
