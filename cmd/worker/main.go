package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/satyaorz/dwdeie/internal/config"
	"github.com/satyaorz/dwdeie/internal/db"
	"github.com/satyaorz/dwdeie/internal/limiter"
	"github.com/satyaorz/dwdeie/internal/metrics"
	"github.com/satyaorz/dwdeie/internal/store"
	"github.com/satyaorz/dwdeie/internal/worker"
)

func main() {
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	lim := limiter.New(cfg.RedisAddr, cfg.CircuitBreakerThresh, cfg.CircuitBreakerCool)
	defer func() { _ = lim.Close() }()

	if err := lim.Ping(ctx); err != nil {
		log.Printf("warning: redis ping failed on startup (will fail-open until reachable): %v", err)
	}

	st := store.New(pool)
	m := metrics.New()

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.Handler())
	metricsMux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	metricsSrv := &http.Server{
		Addr:              cfg.WorkerMetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("worker metrics listening on %s", cfg.WorkerMetricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("worker metrics server error: %v", err)
		}
	}()

	wp := worker.NewPool(worker.Config{
		WorkerCount:    cfg.WorkerCount,
		ClaimBatchSize: cfg.ClaimBatchSize,
		PollInterval:   cfg.PollInterval,
		LeaseDuration:  cfg.LeaseDuration,
		ReaperInterval: cfg.ReaperInterval,
		HTTPTimeout:    cfg.HTTPTimeout,
		MaxAttempts:    cfg.MaxAttempts,
		BackoffBase:    cfg.BackoffBase,
		BackoffMax:     cfg.BackoffMax,
		AllowPrivate:   cfg.AllowPrivateURLs,
	}, st, lim, m)

	wp.Run(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
}
