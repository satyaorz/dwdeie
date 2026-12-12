package models

import (
	"encoding/json"
	"time"
)

const (
	EndpointStatusActive   = "active"
	EndpointStatusDisabled = "disabled"

	DeliveryStatusPending   = "pending"
	DeliveryStatusInFlight  = "in_flight"
	DeliveryStatusDelivered = "delivered"
	DeliveryStatusFailedDLQ = "failed_dlq"
)

type Endpoint struct {
	ID             string    `json:"id"`
	TenantID       string    `json:"tenant_id"`
	URL            string    `json:"url"`
	SecretKey      string    `json:"-"` // Never leak signing secret in API responses.
	EventTypes     []string  `json:"event_types"`
	Status         string    `json:"status"`
	MaxConcurrency int       `json:"max_concurrency"`
	CreatedAt      time.Time `json:"created_at"`
}

type Event struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

type Delivery struct {
	ID            string     `json:"id"`
	EventID       string     `json:"event_id"`
	EndpointID    string     `json:"endpoint_id"`
	Status        string     `json:"status"`
	AttemptCount  int        `json:"attempt_count"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LockedUntil   *time.Time `json:"locked_until,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}

type DeliveryAttempt struct {
	ID                  int64     `json:"id"`
	DeliveryID          string    `json:"delivery_id"`
	AttemptNumber       int       `json:"attempt_number"`
	HTTPStatus          *int      `json:"http_status,omitempty"`
	ResponseBodySnippet *string   `json:"response_body_snippet,omitempty"`
	LatencyMS           *int      `json:"latency_ms,omitempty"`
	ErrorMessage        *string   `json:"error_message,omitempty"`
	AttemptedAt         time.Time `json:"attempted_at"`
}

// ClaimedDelivery bundles a claimed queue row with its event & endpoint metadata
// so workers need only a single DB round trip before firing the HTTP POST.
type ClaimedDelivery struct {
	DeliveryID     string
	EventID        string
	EndpointID     string
	TenantID       string
	EventType      string
	Payload        json.RawMessage
	URL            string
	SecretKey      string
	MaxConcurrency int
	AttemptCount   int
}

type DeliveryDetail struct {
	Delivery Delivery          `json:"delivery"`
	Attempts []DeliveryAttempt `json:"attempts"`
}
