package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/satyaorz/dwdeie/internal/api"
	"github.com/satyaorz/dwdeie/internal/config"
	"github.com/satyaorz/dwdeie/internal/db"
	"github.com/satyaorz/dwdeie/internal/limiter"
	"github.com/satyaorz/dwdeie/internal/metrics"
	"github.com/satyaorz/dwdeie/internal/store"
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

	st := store.New(pool)
	m := metrics.New()
	srv := api.NewServer(
		st,
		m,
		api.WithAllowPrivateURLs(cfg.AllowPrivateURLs),
		api.WithHealthChecks(
			func(r *http.Request) error {
				pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return pool.Ping(pingCtx)
			},
			func(r *http.Request) error {
				pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return lim.Ping(pingCtx)
			},
		),
	)

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           srv.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("API listening on %s (allow_private_urls=%v)", cfg.HTTPAddr, cfg.AllowPrivateURLs)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("api server error: %v", err)
		}
	case <-ctx.Done():
		log.Println("shutting down API server...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown error: %v", err)
		}
	}
}
