package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime settings loaded from environment variables.
type Config struct {
	HTTPAddr             string
	WorkerMetricsAddr    string
	DatabaseURL          string
	RedisAddr            string
	AllowPrivateURLs     bool
	WorkerCount          int
	ClaimBatchSize       int
	PollInterval         time.Duration
	LeaseDuration        time.Duration
	ReaperInterval       time.Duration
	HTTPTimeout          time.Duration
	MaxAttempts          int
	BackoffBase          time.Duration
	BackoffMax           time.Duration
	CircuitBreakerThresh int
	CircuitBreakerCool   time.Duration
}

func Load() Config {
	return Config{
		HTTPAddr:             envString("HTTP_ADDR", ":8080"),
		WorkerMetricsAddr:    envString("WORKER_METRICS_ADDR", ":9091"),
		DatabaseURL:          envString("DATABASE_URL", "postgres://webhook:webhook@localhost:5432/webhook_engine?sslmode=disable"),
		RedisAddr:            envString("REDIS_ADDR", "localhost:6379"),
		AllowPrivateURLs:     envBool("ALLOW_PRIVATE_URLS", false),
		WorkerCount:          envInt("WORKER_COUNT", 16),
		ClaimBatchSize:       envInt("CLAIM_BATCH_SIZE", 20),
		PollInterval:         envDuration("POLL_INTERVAL", 200*time.Millisecond),
		LeaseDuration:        envDuration("LEASE_DURATION", 30*time.Second),
		ReaperInterval:       envDuration("REAPER_INTERVAL", 5*time.Second),
		HTTPTimeout:          envDuration("HTTP_TIMEOUT", 8*time.Second),
		MaxAttempts:          envInt("MAX_ATTEMPTS", 5),
		BackoffBase:          envDuration("BACKOFF_BASE", 1*time.Second),
		BackoffMax:           envDuration("BACKOFF_MAX", 60*time.Second),
		CircuitBreakerThresh: envInt("CIRCUIT_BREAKER_THRESHOLD", 10),
		CircuitBreakerCool:   envDuration("CIRCUIT_BREAKER_COOLDOWN", 60*time.Second),
	}
}

func envString(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
