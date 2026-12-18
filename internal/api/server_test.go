package api

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/satyaorz/dwdeie/internal/metrics"
)

func testMetrics(t *testing.T) *metrics.Metrics {
	t.Helper()
	reg := prometheus.NewRegistry()
	orig := prometheus.DefaultRegisterer
	prometheus.DefaultRegisterer = reg
	t.Cleanup(func() { prometheus.DefaultRegisterer = orig })
	return metrics.New()
}

func TestHealthEndpoint(t *testing.T) {
	srv := NewServer(nil, testMetrics(t))
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected application/json, got %q", ct)
	}
}

func TestReadyEndpointReturns503WhenDBDown(t *testing.T) {
	srv := NewServer(nil, testMetrics(t), WithHealthChecks(
		func(r *http.Request) error { return errors.New("connection refused") },
		func(r *http.Request) error { return nil },
	))
	req := httptest.NewRequest(http.MethodGet, "/ready", nil)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestCreateEndpointRejectsSSRFWhenDisabled(t *testing.T) {
	srv := NewServer(nil, testMetrics(t), WithAllowPrivateURLs(false))
	body := []byte(`{"tenant_id":"t1","url":"http://169.254.169.254/latest/meta-data/","event_types":["payment.succeeded"]}`)
	req := httptest.NewRequest(http.MethodPost, "/endpoints", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for metadata SSRF URL, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestIngestEventValidation(t *testing.T) {
	srv := NewServer(nil, testMetrics(t))

	// Missing Idempotency-Key.
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader([]byte(`{"tenant_id":"t1","event_type":"payment.succeeded","payload":{"id":"1"}}`)))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing idempotency key, got %d", rec.Code)
	}

	// Unknown JSON field rejected.
	req = httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader([]byte(`{"tenant_id":"t1","event_type":"x","payload":{},"extra":1}`)))
	req.Header.Set("Idempotency-Key", "k1")
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown field, got %d", rec.Code)
	}
}

func TestDeliveryInvalidUUIDReturns400(t *testing.T) {
	srv := NewServer(nil, testMetrics(t))

	for _, path := range []string{"/deliveries/not-a-uuid", "/deliveries/not-a-uuid/replay"} {
		method := http.MethodGet
		if path == "/deliveries/not-a-uuid/replay" {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, path, nil)
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s: expected 400, got %d", method, path, rec.Code)
		}
	}
}
