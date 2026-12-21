package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/satyaorz/dwdeie/internal/limiter"
	"github.com/satyaorz/dwdeie/internal/metrics"
	"github.com/satyaorz/dwdeie/internal/models"
	"github.com/satyaorz/dwdeie/internal/retry"
	"github.com/satyaorz/dwdeie/internal/security"
	"github.com/satyaorz/dwdeie/internal/signing"
	"github.com/satyaorz/dwdeie/internal/store"
)

const maxResponseSnippetBytes = 1024

type Config struct {
	WorkerCount    int
	ClaimBatchSize int
	PollInterval   time.Duration
	LeaseDuration  time.Duration
	ReaperInterval time.Duration
	HTTPTimeout    time.Duration
	MaxAttempts    int
	BackoffBase    time.Duration
	BackoffMax     time.Duration
	AllowPrivate   bool
}

type Pool struct {
	cfg     Config
	store   *store.Store
	limiter *limiter.Limiter
	metrics *metrics.Metrics
	client  *http.Client
	jobs    chan models.ClaimedDelivery
}

func NewPool(cfg Config, st *store.Store, lim *limiter.Limiter, m *metrics.Metrics) *Pool {
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = 8
	}
	if cfg.ClaimBatchSize <= 0 {
		cfg.ClaimBatchSize = 20
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 200 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = 5 * time.Second
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 8 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = time.Second
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 60 * time.Second
	}
	return &Pool{
		cfg:     cfg,
		store:   st,
		limiter: lim,
		metrics: m,
		client:  security.NewSafeHTTPClient(cfg.HTTPTimeout, cfg.AllowPrivate),
		jobs:    make(chan models.ClaimedDelivery, cfg.WorkerCount*2),
	}
}

// Run starts worker goroutines, the zombie-worker reaper, and the SKIP LOCKED
// dispatcher loop until ctx is canceled.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := 0; i < p.cfg.WorkerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			p.runWorker(ctx, workerID)
		}(i + 1)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runReaper(ctx)
	}()

	log.Printf("worker pool started: workers=%d batch=%d lease=%s max_attempts=%d allow_private=%v",
		p.cfg.WorkerCount, p.cfg.ClaimBatchSize, p.cfg.LeaseDuration, p.cfg.MaxAttempts, p.cfg.AllowPrivate)

	p.runDispatcher(ctx)
	close(p.jobs)
	wg.Wait()
	log.Println("worker pool stopped cleanly")
}

func (p *Pool) runDispatcher(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		// Claim only when queue buffer has room so claimed leases don't sit idle in memory.
		available := cap(p.jobs) - len(p.jobs)
		if available > 0 {
			batch := p.cfg.ClaimBatchSize
			if batch > available {
				batch = available
			}
			items, err := p.store.ClaimDueDeliveries(ctx, batch, p.cfg.LeaseDuration)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("dispatcher claim error: %v", err)
			} else {
				for _, item := range items {
					select {
					case p.jobs <- item:
					case <-ctx.Done():
						// Release unstarted claim back to pending on shutdown.
						_ = p.store.DeferDelivery(context.Background(), item.DeliveryID, 0)
						return
					}
				}
				// If we filled the batch, immediately poll again without waiting for the ticker.
				if len(items) == batch {
					continue
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Pool) runReaper(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.ReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reaped, err := p.store.ReapStuckDeliveries(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("reaper error: %v", err)
				continue
			}
			if reaped > 0 {
				p.metrics.ReapedTotal.Add(float64(reaped))
				log.Printf("reaper reclaimed %d stuck deliveries", reaped)
			}
		}
	}
}

func (p *Pool) runWorker(ctx context.Context, workerID int) {
	for item := range p.jobs {
		p.metrics.ActiveWorkers.Inc()
		p.processDelivery(ctx, workerID, item)
		p.metrics.ActiveWorkers.Dec()
	}
}

func (p *Pool) processDelivery(ctx context.Context, workerID int, item models.ClaimedDelivery) {
	// If shutting down before starting the HTTP request, defer cleanly.
	if ctx.Err() != nil {
		_ = p.store.DeferDelivery(context.Background(), item.DeliveryID, 0)
		return
	}

	// 1. Check circuit breaker (fail-open if Redis is temporarily unreachable).
	if p.limiter != nil {
		open, ttl, err := p.limiter.IsCircuitOpen(ctx, item.EndpointID)
		if err != nil {
			log.Printf("worker=%d redis circuit check failed (fail-open): %v", workerID, err)
		} else if open {
			deferDelay := ttl
			if deferDelay < time.Second {
				deferDelay = time.Second
			}
			p.metrics.DeliveryAttemptsTotal.WithLabelValues("deferred").Inc()
			if err := p.store.DeferDelivery(context.Background(), item.DeliveryID, deferDelay); err != nil {
				log.Printf("worker=%d defer delivery %s error: %v", workerID, item.DeliveryID, err)
			}
			return
		}

		// 2. Acquire per-endpoint concurrency slot (noisy-neighbor isolation).
		token, acquired, err := p.limiter.Acquire(ctx, item.EndpointID, item.MaxConcurrency, p.cfg.LeaseDuration)
		if err != nil {
			log.Printf("worker=%d redis acquire failed (fail-open): %v", workerID, err)
		} else if !acquired {
			p.metrics.DeliveryAttemptsTotal.WithLabelValues("deferred").Inc()
			if err := p.store.DeferDelivery(context.Background(), item.DeliveryID, 1*time.Second); err != nil {
				log.Printf("worker=%d defer delivery %s error: %v", workerID, item.DeliveryID, err)
			}
			return
		} else {
			defer func() {
				relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := p.limiter.Release(relCtx, item.EndpointID, token); err != nil {
					log.Printf("worker=%d redis release error: %v", workerID, err)
				}
			}()
		}
	}

	// 3. Sign payload (Stripe-style HMAC-SHA256).
	now := time.Now().UTC()
	sigHeader, tsStr := signing.Sign(item.SecretKey, item.Payload, now)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, item.URL, bytes.NewReader(item.Payload))
	if err != nil {
		p.recordFailure(item, nil, nil, 0, fmt.Sprintf("build request: %v", err), retry.OutcomePermanent)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(signing.HeaderSignature, sigHeader)
	req.Header.Set(signing.HeaderTimestamp, tsStr)
	req.Header.Set(signing.HeaderEventID, item.EventID)
	req.Header.Set(signing.HeaderDelivery, item.DeliveryID)

	start := time.Now()
	resp, err := p.client.Do(req)
	latency := time.Since(start)
	latencyMS := int(latency.Milliseconds())

	if err != nil {
		statusClass := "network_error"
		outcome := retry.OutcomeRetryable
		if errors.Is(err, security.ErrBlockedHost) || errors.Is(err, security.ErrInvalidURL) {
			statusClass = "ssrf_blocked"
			outcome = retry.OutcomePermanent
		}
		p.metrics.DeliveryDurationSeconds.WithLabelValues(statusClass).Observe(latency.Seconds())
		p.recordFailure(item, nil, nil, latencyMS, err.Error(), outcome)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	snippetBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseSnippetBytes))
	snippet := string(snippetBytes)
	statusCode := resp.StatusCode
	statusClass := fmt.Sprintf("%dxx", statusCode/100)
	p.metrics.DeliveryDurationSeconds.WithLabelValues(statusClass).Observe(latency.Seconds())

	outcome := retry.ClassifyHTTPStatus(statusCode)
	if outcome == retry.OutcomeSuccess {
		attemptNum := item.AttemptCount + 1
		updated, err := p.store.RecordAttempt(context.Background(), store.AttemptOutcome{
			DeliveryID:    item.DeliveryID,
			AttemptNumber: attemptNum,
			HTTPStatus:    &statusCode,
			BodySnippet:   &snippet,
			LatencyMS:     &latencyMS,
			NewStatus:     models.DeliveryStatusDelivered,
			NextAttemptAt: time.Now().UTC(),
		})
		if err != nil {
			log.Printf("worker=%d record success %s error: %v", workerID, item.DeliveryID, err)
			return
		}
		if updated {
			p.metrics.DeliveryAttemptsTotal.WithLabelValues("delivered").Inc()
			if p.limiter != nil {
				_ = p.limiter.RecordSuccess(context.Background(), item.EndpointID)
			}
		}
		return
	}

	errMsg := fmt.Sprintf("http %d", statusCode)
	p.recordFailure(item, &statusCode, &snippet, latencyMS, errMsg, outcome)
}

func (p *Pool) recordFailure(item models.ClaimedDelivery, httpStatus *int, snippet *string, latencyMS int, errMsg string, outcome retry.Outcome) {
	attemptNum := item.AttemptCount + 1
	newStatus := models.DeliveryStatusFailedDLQ
	nextAttempt := time.Now().UTC()
	metricOutcome := "dlq"

	if outcome == retry.OutcomeRetryable && attemptNum < p.cfg.MaxAttempts {
		delay := retry.NextDelay(attemptNum, p.cfg.BackoffBase, p.cfg.BackoffMax)
		newStatus = models.DeliveryStatusPending
		nextAttempt = time.Now().UTC().Add(delay)
		metricOutcome = "retry"
	}

	updated, err := p.store.RecordAttempt(context.Background(), store.AttemptOutcome{
		DeliveryID:    item.DeliveryID,
		AttemptNumber: attemptNum,
		HTTPStatus:    httpStatus,
		BodySnippet:   snippet,
		LatencyMS:     &latencyMS,
		ErrorMessage:  &errMsg,
		NewStatus:     newStatus,
		NextAttemptAt: nextAttempt,
	})
	if err != nil {
		log.Printf("record failure %s error: %v", item.DeliveryID, err)
		return
	}
	if !updated {
		return
	}

	p.metrics.DeliveryAttemptsTotal.WithLabelValues(metricOutcome).Inc()
	if newStatus == models.DeliveryStatusFailedDLQ {
		p.metrics.DLQTotal.Inc()
	}

	if p.limiter != nil {
		tripped, err := p.limiter.RecordFailure(context.Background(), item.EndpointID)
		if err != nil {
			log.Printf("redis record failure error: %v", err)
		} else if tripped {
			p.metrics.CircuitBreakerTrips.Inc()
			log.Printf("circuit breaker opened for endpoint %s", item.EndpointID)
		}
	}
}
