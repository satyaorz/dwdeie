package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	IngestionTotal          *prometheus.CounterVec
	DeliveryAttemptsTotal   *prometheus.CounterVec
	DeliveryDurationSeconds *prometheus.HistogramVec
	DLQTotal                prometheus.Counter
	ActiveWorkers           prometheus.Gauge
	ReapedTotal             prometheus.Counter
	CircuitBreakerTrips     prometheus.Counter
}

func New() *Metrics {
	return &Metrics{
		IngestionTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_ingestion_total",
			Help: "Total events ingested by outcome (accepted, deduplicated, error).",
		}, []string{"result"}),
		DeliveryAttemptsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_delivery_attempts_total",
			Help: "Total outbound webhook delivery attempts by outcome (delivered, retry, dlq, deferred).",
		}, []string{"outcome"}),
		DeliveryDurationSeconds: promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "webhook_delivery_duration_seconds",
			Help:    "Outbound webhook HTTP delivery latency in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"status_class"}),
		DLQTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "webhook_dlq_total",
			Help: "Total deliveries moved to the dead-letter queue.",
		}),
		ActiveWorkers: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "webhook_active_workers",
			Help: "Number of worker goroutines currently processing a delivery.",
		}),
		ReapedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "webhook_reaped_total",
			Help: "Total stuck in_flight deliveries reclaimed after lease expiry.",
		}),
		CircuitBreakerTrips: promauto.NewCounter(prometheus.CounterOpts{
			Name: "webhook_circuit_breaker_trips_total",
			Help: "Total times an endpoint circuit breaker tripped open.",
		}),
	}
}
