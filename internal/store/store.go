package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/satyaorz/dwdeie/internal/models"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrInvalidTransition = errors.New("delivery is not eligible for replay")
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

type CreateEndpointInput struct {
	TenantID       string
	URL            string
	SecretKey      string
	EventTypes     []string
	MaxConcurrency int
}

func (s *Store) CreateEndpoint(ctx context.Context, in CreateEndpointInput) (models.Endpoint, error) {
	if in.MaxConcurrency <= 0 {
		in.MaxConcurrency = 5
	}
	var ep models.Endpoint
	err := s.pool.QueryRow(ctx, `
		INSERT INTO endpoints (tenant_id, url, secret_key, event_types, max_concurrency)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, tenant_id, url, secret_key, event_types, status, max_concurrency, created_at
	`, in.TenantID, in.URL, in.SecretKey, in.EventTypes, in.MaxConcurrency).Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.SecretKey, &ep.EventTypes, &ep.Status, &ep.MaxConcurrency, &ep.CreatedAt,
	)
	if err != nil {
		return models.Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}
	return ep, nil
}

func (s *Store) ListEndpoints(ctx context.Context, tenantID string) ([]models.Endpoint, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if tenantID != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, tenant_id, url, secret_key, event_types, status, max_concurrency, created_at
			FROM endpoints
			WHERE tenant_id = $1
			ORDER BY created_at DESC
		`, tenantID)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, tenant_id, url, secret_key, event_types, status, max_concurrency, created_at
			FROM endpoints
			ORDER BY created_at DESC
		`)
	}
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()

	endpoints := make([]models.Endpoint, 0)
	for rows.Next() {
		var ep models.Endpoint
		if err := rows.Scan(
			&ep.ID, &ep.TenantID, &ep.URL, &ep.SecretKey, &ep.EventTypes, &ep.Status, &ep.MaxConcurrency, &ep.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		endpoints = append(endpoints, ep)
	}
	return endpoints, rows.Err()
}

type IngestEventInput struct {
	TenantID       string
	IdempotencyKey string
	EventType      string
	Payload        json.RawMessage
}

type IngestEventResult struct {
	EventID      string   `json:"event_id"`
	DeliveryIDs  []string `json:"delivery_ids"`
	Deduplicated bool     `json:"deduplicated"`
}

// IngestEvent stores the event and fans out initial pending deliveries inside
// a single ACID transaction (transactional outbox pattern).
func (s *Store) IngestEvent(ctx context.Context, in IngestEventInput) (IngestEventResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return IngestEventResult{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var eventID string
	err = tx.QueryRow(ctx, `
		INSERT INTO events (tenant_id, idempotency_key, event_type, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id
	`, in.TenantID, in.IdempotencyKey, in.EventType, in.Payload).Scan(&eventID)

	if errors.Is(err, pgx.ErrNoRows) {
		// Idempotent retry: fetch existing event and its queued delivery IDs.
		if err := tx.QueryRow(ctx, `
			SELECT id FROM events WHERE tenant_id = $1 AND idempotency_key = $2
		`, in.TenantID, in.IdempotencyKey).Scan(&eventID); err != nil {
			return IngestEventResult{}, fmt.Errorf("fetch existing event: %w", err)
		}
		ids, err := fetchDeliveryIDs(ctx, tx, eventID)
		if err != nil {
			return IngestEventResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return IngestEventResult{}, fmt.Errorf("commit tx: %w", err)
		}
		return IngestEventResult{
			EventID:      eventID,
			DeliveryIDs:  ids,
			Deduplicated: true,
		}, nil
	}
	if err != nil {
		return IngestEventResult{}, fmt.Errorf("insert event: %w", err)
	}

	rows, err := tx.Query(ctx, `
		INSERT INTO deliveries (event_id, endpoint_id, status, next_attempt_at)
		SELECT $1, id, $4, NOW()
		FROM endpoints
		WHERE tenant_id = $2
		  AND status = $5
		  AND $3 = ANY(event_types)
		RETURNING id
	`, eventID, in.TenantID, in.EventType, models.DeliveryStatusPending, models.EndpointStatusActive)
	if err != nil {
		return IngestEventResult{}, fmt.Errorf("fan out deliveries: %w", err)
	}

	deliveryIDs := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return IngestEventResult{}, fmt.Errorf("scan delivery id: %w", err)
		}
		deliveryIDs = append(deliveryIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return IngestEventResult{}, fmt.Errorf("delivery rows err: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return IngestEventResult{}, fmt.Errorf("commit tx: %w", err)
	}
	return IngestEventResult{
		EventID:      eventID,
		DeliveryIDs:  deliveryIDs,
		Deduplicated: false,
	}, nil
}

func fetchDeliveryIDs(ctx context.Context, tx pgx.Tx, eventID string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT id FROM deliveries WHERE event_id = $1 ORDER BY created_at`, eventID)
	if err != nil {
		return nil, fmt.Errorf("fetch delivery ids: %w", err)
	}
	defer rows.Close()

	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan delivery id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ClaimDueDeliveries atomically claims up to batchSize due deliveries using
// FOR UPDATE SKIP LOCKED so concurrent workers grab disjoint batches with zero blocking.
func (s *Store) ClaimDueDeliveries(ctx context.Context, batchSize int, lease time.Duration) ([]models.ClaimedDelivery, error) {
	if batchSize <= 0 {
		batchSize = 10
	}
	leaseMS := lease.Milliseconds()

	rows, err := s.pool.Query(ctx, `
		WITH due AS (
			SELECT id
			FROM deliveries
			WHERE status = $1
			  AND next_attempt_at <= NOW()
			ORDER BY next_attempt_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		),
		claimed AS (
			UPDATE deliveries d
			SET status = $3,
				locked_until = NOW() + ($4 * INTERVAL '1 millisecond')
			FROM due
			WHERE d.id = due.id
			RETURNING d.id, d.event_id, d.endpoint_id, d.attempt_count
		)
		SELECT
			c.id,
			c.event_id,
			c.endpoint_id,
			e.tenant_id,
			e.event_type,
			e.payload,
			ep.url,
			ep.secret_key,
			ep.max_concurrency,
			c.attempt_count
		FROM claimed c
		JOIN events e ON e.id = c.event_id
		JOIN endpoints ep ON ep.id = c.endpoint_id
	`, models.DeliveryStatusPending, batchSize, models.DeliveryStatusInFlight, leaseMS)
	if err != nil {
		return nil, fmt.Errorf("claim due deliveries: %w", err)
	}
	defer rows.Close()

	items := make([]models.ClaimedDelivery, 0)
	for rows.Next() {
		var item models.ClaimedDelivery
		if err := rows.Scan(
			&item.DeliveryID,
			&item.EventID,
			&item.EndpointID,
			&item.TenantID,
			&item.EventType,
			&item.Payload,
			&item.URL,
			&item.SecretKey,
			&item.MaxConcurrency,
			&item.AttemptCount,
		); err != nil {
			return nil, fmt.Errorf("scan claimed delivery: %w", err)
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

type AttemptOutcome struct {
	DeliveryID    string
	AttemptNumber int
	HTTPStatus    *int
	BodySnippet   *string
	LatencyMS     *int
	ErrorMessage  *string
	NewStatus     string
	NextAttemptAt time.Time
}

// RecordAttempt atomically logs the attempt audit row and updates delivery state.
// Guarding with WHERE status = 'in_flight' prevents a stale zombie worker from
// overwriting a delivery already reclaimed and processed by another worker.
func (s *Store) RecordAttempt(ctx context.Context, out AttemptOutcome) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = $1,
			attempt_count = $2,
			next_attempt_at = $3,
			locked_until = NULL
		WHERE id = $4
		  AND status = $5
	`, out.NewStatus, out.AttemptNumber, out.NextAttemptAt, out.DeliveryID, models.DeliveryStatusInFlight)
	if err != nil {
		return false, fmt.Errorf("update delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Another worker already reclaimed or finalized this row.
		return false, nil
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO delivery_attempts (
			delivery_id, attempt_number, http_status, response_body_snippet, latency_ms, error_message
		)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, out.DeliveryID, out.AttemptNumber, out.HTTPStatus, out.BodySnippet, out.LatencyMS, out.ErrorMessage)
	if err != nil {
		return false, fmt.Errorf("insert delivery attempt: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx: %w", err)
	}
	return true, nil
}

// DeferDelivery returns a claimed row to pending without incrementing attempt_count
// (used when per-endpoint concurrency is full or circuit breaker is open).
func (s *Store) DeferDelivery(ctx context.Context, deliveryID string, delay time.Duration) error {
	delayMS := delay.Milliseconds()
	_, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = $1,
			locked_until = NULL,
			next_attempt_at = NOW() + ($2 * INTERVAL '1 millisecond')
		WHERE id = $3
		  AND status = $4
	`, models.DeliveryStatusPending, delayMS, deliveryID, models.DeliveryStatusInFlight)
	if err != nil {
		return fmt.Errorf("defer delivery: %w", err)
	}
	return nil
}

// ReapStuckDeliveries reclaims in_flight rows whose visibility timeout expired.
func (s *Store) ReapStuckDeliveries(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = $1,
			locked_until = NULL,
			next_attempt_at = NOW()
		WHERE status = $2
		  AND locked_until < NOW()
	`, models.DeliveryStatusPending, models.DeliveryStatusInFlight)
	if err != nil {
		return 0, fmt.Errorf("reap stuck deliveries: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (s *Store) GetDeliveryDetail(ctx context.Context, deliveryID string) (models.DeliveryDetail, error) {
	var d models.Delivery
	err := s.pool.QueryRow(ctx, `
		SELECT id, event_id, endpoint_id, status, attempt_count, next_attempt_at, locked_until, created_at
		FROM deliveries
		WHERE id = $1
	`, deliveryID).Scan(
		&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.AttemptCount, &d.NextAttemptAt, &d.LockedUntil, &d.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.DeliveryDetail{}, ErrNotFound
	}
	if err != nil {
		return models.DeliveryDetail{}, fmt.Errorf("get delivery: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, delivery_id, attempt_number, http_status, response_body_snippet, latency_ms, error_message, attempted_at
		FROM delivery_attempts
		WHERE delivery_id = $1
		ORDER BY attempt_number ASC, id ASC
	`, deliveryID)
	if err != nil {
		return models.DeliveryDetail{}, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()

	attempts := make([]models.DeliveryAttempt, 0)
	for rows.Next() {
		var a models.DeliveryAttempt
		if err := rows.Scan(
			&a.ID, &a.DeliveryID, &a.AttemptNumber, &a.HTTPStatus, &a.ResponseBodySnippet, &a.LatencyMS, &a.ErrorMessage, &a.AttemptedAt,
		); err != nil {
			return models.DeliveryDetail{}, fmt.Errorf("scan attempt: %w", err)
		}
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return models.DeliveryDetail{}, fmt.Errorf("attempts rows err: %w", err)
	}
	return models.DeliveryDetail{
		Delivery: d,
		Attempts: attempts,
	}, nil
}

// ReplayDelivery resets a failed_dlq delivery back to pending for manual recovery.
func (s *Store) ReplayDelivery(ctx context.Context, deliveryID string) (models.Delivery, error) {
	var d models.Delivery
	err := s.pool.QueryRow(ctx, `
		UPDATE deliveries
		SET status = $1,
			attempt_count = 0,
			next_attempt_at = NOW(),
			locked_until = NULL
		WHERE id = $2
		  AND status = $3
		RETURNING id, event_id, endpoint_id, status, attempt_count, next_attempt_at, locked_until, created_at
	`, models.DeliveryStatusPending, deliveryID, models.DeliveryStatusFailedDLQ).Scan(
		&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.AttemptCount, &d.NextAttemptAt, &d.LockedUntil, &d.CreatedAt,
	)
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return models.Delivery{}, fmt.Errorf("replay delivery: %w", err)
	}

	// Distinguish 404 (missing) vs 409 (exists but not failed_dlq).
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM deliveries WHERE id = $1)`, deliveryID).Scan(&exists); err != nil {
		return models.Delivery{}, fmt.Errorf("check delivery exists: %w", err)
	}
	if !exists {
		return models.Delivery{}, ErrNotFound
	}
	return models.Delivery{}, ErrInvalidTransition
}

// ListDeliveries optionally filters by status (e.g., failed_dlq) with a limit.
func (s *Store) ListDeliveries(ctx context.Context, status string, limit int) ([]models.Delivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var (
		rows pgx.Rows
		err  error
	)
	if status != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, event_id, endpoint_id, status, attempt_count, next_attempt_at, locked_until, created_at
			FROM deliveries
			WHERE status = $1
			ORDER BY created_at DESC
			LIMIT $2
		`, status, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, event_id, endpoint_id, status, attempt_count, next_attempt_at, locked_until, created_at
			FROM deliveries
			ORDER BY created_at DESC
			LIMIT $1
		`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()

	list := make([]models.Delivery, 0)
	for rows.Next() {
		var d models.Delivery
		if err := rows.Scan(
			&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.AttemptCount, &d.NextAttemptAt, &d.LockedUntil, &d.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		list = append(list, d)
	}
	return list, rows.Err()
}
