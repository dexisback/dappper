package config

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	GatewayAddr   string
	SearchAddr    string
	CacheAddr     string
	CatalogAddr   string
	InventoryAddr string

	CollectorAddr string
	QueryAddr     string

	TraceDir     string
	DatabasePath string

	RuntimeSamplingProbability    float64
	CollectionSamplingProbability float64
}

func Load() (Config, error) {
	cfg := Config{
		GatewayAddr:   env("GATEWAY_ADDR", ":8080"),
		SearchAddr:    env("SEARCH_ADDR", ":8082"),
		CacheAddr:     env("CACHE_ADDR", ":8083"),
		CatalogAddr:   env("CATALOG_ADDR", ":8084"),
		InventoryAddr: env("INVENTORY_ADDR", ":8085"),

		CollectorAddr: env("COLLECTOR_ADDR", ":8081"),
		QueryAddr:     env("QUERY_ADDR", ":8090"),

		TraceDir:     env("TRACE_DIR", "data/traces"),
		DatabasePath: env("DATABASE_PATH", "data/traces/dapper.db"),

		RuntimeSamplingProbability:    1.0,
		CollectionSamplingProbability: 1.0,
	}

	var err error //parse sampling probabilities from environment variables

	cfg.RuntimeSamplingProbability, err = probability(
		"RUNTIME_SAMPLING_PROBABILITY",
		cfg.RuntimeSamplingProbability,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.CollectionSamplingProbability, err = probability(
		"COLLECTION_SAMPLING_PROBABILITY",
		cfg.CollectionSamplingProbability,
	)
	if err != nil {
		return Config{}, err
	}

	return cfg, nil

}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}

// probability parses and validates a sampling probability:
func probability(key string, fallback float64) (float64, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a number: %w", key, err)
	}
	if parsed < 0 || parsed > 1 {
		return 0, fmt.Errorf("%s must be between 0 and 1", key)
	}

	return parsed, nil
}
