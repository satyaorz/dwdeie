package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/satyaorz/dwdeie/internal/metrics"
	"github.com/satyaorz/dwdeie/internal/models"
	"github.com/satyaorz/dwdeie/internal/security"
	"github.com/satyaorz/dwdeie/internal/store"
)

const maxRequestBodyBytes = 1 << 20 // 1 MiB

type Server struct {
	store        *store.Store
	metrics      *metrics.Metrics
	allowPrivate bool
	pingDB       func(r *http.Request) error
	pingRedis    func(r *http.Request) error
}

type Option func(*Server)

func WithAllowPrivateURLs(allow bool) Option {
	return func(s *Server) {
		s.allowPrivate = allow
	}
}

func WithHealthChecks(pingDB, pingRedis func(r *http.Request) error) Option {
	return func(s *Server) {
		s.pingDB = pingDB
		s.pingRedis = pingRedis
	}
}

func NewServer(st *store.Store, m *metrics.Metrics, opts ...Option) *Server {
	s := &Server{
		store:   st,
		metrics: m,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)
	mux.Handle("GET /metrics", promhttp.Handler())

	mux.HandleFunc("POST /endpoints", s.handleCreateEndpoint)
	mux.HandleFunc("GET /endpoints", s.handleListEndpoints)
	mux.HandleFunc("POST /events", s.handleIngestEvent)
	mux.HandleFunc("GET /deliveries", s.handleListDeliveries)
	mux.HandleFunc("GET /deliveries/{id}", s.handleGetDelivery)
	mux.HandleFunc("POST /deliveries/{id}/replay", s.handleReplayDelivery)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	status := map[string]string{
		"status":   "ready",
		"postgres": "ok",
		"redis":    "ok",
	}
	code := http.StatusOK

	if s.pingDB != nil {
		if err := s.pingDB(r); err != nil {
			status["status"] = "not_ready"
			status["postgres"] = err.Error()
			code = http.StatusServiceUnavailable
		}
	}
	if s.pingRedis != nil {
		if err := s.pingRedis(r); err != nil {
			status["status"] = "not_ready"
			status["redis"] = err.Error()
			code = http.StatusServiceUnavailable
		}
	}
	writeJSON(w, code, status)
}

type createEndpointRequest struct {
	TenantID       string   `json:"tenant_id"`
	URL            string   `json:"url"`
	SecretKey      string   `json:"secret_key,omitempty"`
	EventTypes     []string `json:"event_types"`
	MaxConcurrency int      `json:"max_concurrency,omitempty"`
}

type createEndpointResponse struct {
	Endpoint  models.Endpoint `json:"endpoint"`
	SecretKey string          `json:"secret_key"` // Returned once on creation.
}

func (s *Server) handleCreateEndpoint(w http.ResponseWriter, r *http.Request) {
	var req createEndpointRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req.TenantID = strings.TrimSpace(req.TenantID)
	req.URL = strings.TrimSpace(req.URL)
	if req.TenantID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tenant_id is required"})
		return
	}
	if err := security.ValidateWebhookURL(req.URL, s.allowPrivate); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(req.EventTypes) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "at least one event_type is required"})
		return
	}
	for i := range req.EventTypes {
		req.EventTypes[i] = strings.TrimSpace(req.EventTypes[i])
		if req.EventTypes[i] == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "event_types must not contain empty values"})
			return
		}
	}
	if req.MaxConcurrency < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "max_concurrency must be positive"})
		return
	}
	if req.SecretKey == "" {
		secret, err := generateSecret()
		if err != nil {
			log.Printf("generate secret error: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to generate secret"})
			return
		}
		req.SecretKey = secret
	}

	ep, err := s.store.CreateEndpoint(r.Context(), store.CreateEndpointInput{
		TenantID:       req.TenantID,
		URL:            req.URL,
		SecretKey:      req.SecretKey,
		EventTypes:     req.EventTypes,
		MaxConcurrency: req.MaxConcurrency,
	})
	if err != nil {
		log.Printf("create endpoint error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to create endpoint"})
		return
	}

	writeJSON(w, http.StatusCreated, createEndpointResponse{
		Endpoint:  ep,
		SecretKey: ep.SecretKey,
	})
}

func (s *Server) handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	tenantID := strings.TrimSpace(r.URL.Query().Get("tenant_id"))
	endpoints, err := s.store.ListEndpoints(r.Context(), tenantID)
	if err != nil {
		log.Printf("list endpoints error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list endpoints"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"endpoints": endpoints})
}

type ingestEventRequest struct {
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
}

func (s *Server) handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	var req ingestEventRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	req.TenantID = strings.TrimSpace(req.TenantID)
	req.EventType = strings.TrimSpace(req.EventType)
	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		idempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	}

	if req.TenantID == "" {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tenant_id is required"})
		return
	}
	if req.EventType == "" {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "event_type is required"})
		return
	}
	if idempotencyKey == "" {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key header or idempotency_key field is required"})
		return
	}
	if len(req.Payload) == 0 || !json.Valid(req.Payload) {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "payload must be valid json"})
		return
	}

	res, err := s.store.IngestEvent(r.Context(), store.IngestEventInput{
		TenantID:       req.TenantID,
		IdempotencyKey: idempotencyKey,
		EventType:      req.EventType,
		Payload:        req.Payload,
	})
	if err != nil {
		s.metrics.IngestionTotal.WithLabelValues("error").Inc()
		log.Printf("ingest event error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to ingest event"})
		return
	}

	if res.Deduplicated {
		s.metrics.IngestionTotal.WithLabelValues("deduplicated").Inc()
		writeJSON(w, http.StatusOK, res)
		return
	}
	s.metrics.IngestionTotal.WithLabelValues("accepted").Inc()
	writeJSON(w, http.StatusAccepted, res)
}

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	if status != "" {
		switch status {
		case models.DeliveryStatusPending, models.DeliveryStatusInFlight, models.DeliveryStatusDelivered, models.DeliveryStatusFailedDLQ:
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid status filter"})
			return
		}
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be a positive integer"})
			return
		}
		limit = n
	}

	deliveries, err := s.store.ListDeliveries(r.Context(), status, limit)
	if err != nil {
		log.Printf("list deliveries error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list deliveries"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries})
}

func (s *Server) handleGetDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid delivery id"})
		return
	}

	detail, err := s.store.GetDeliveryDetail(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "delivery not found"})
		return
	}
	if err != nil {
		log.Printf("get delivery error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to get delivery"})
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleReplayDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid delivery id"})
		return
	}

	d, err := s.store.ReplayDelivery(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "delivery not found"})
		return
	}
	if errors.Is(err, store.ErrInvalidTransition) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "only failed_dlq deliveries can be replayed"})
		return
	}
	if err != nil {
		log.Printf("replay delivery error: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to replay delivery"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"delivery":  d,
		"replayed":  true,
		"timestamp": time.Now().UTC(),
	})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain a single json object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		log.Printf("marshal json error: %v", err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"internal encoding error"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func generateSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "whsec_" + hex.EncodeToString(b), nil
}
