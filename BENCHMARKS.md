# Benchmarks (Measured Locally)

All numbers below were measured on the local development machine running PostgreSQL 16 (`postgres:16-alpine`), Redis 7 (`redis:7-alpine`), `cmd/api`, `cmd/worker`, and `cmd/mockreceiver` over loopback (`127.0.0.1`).

## Test Configuration

- **Workload:** 200 unique `payment.succeeded` events, 1 active endpoint (`max_concurrency=16`)
- **Producer concurrency:** 10 concurrent HTTP threads (`POST /events` with unique `Idempotency-Key`)
- **Worker config:** `WORKER_COUNT=16`, `CLAIM_BATCH_SIZE=32`, `POLL_INTERVAL=50ms`, `ALLOW_PRIVATE_URLS=true`
- **Mock receiver:** `0ms` injected latency, `0%` error injection, HMAC-SHA256 verification enabled (`-secret whsec_bench`), duplicate detection enabled (`-dedupe=true`)
- **Date measured:** 2026-12-26

## Results

### Ingestion (`POST /events` → `202 Accepted`)

- **Total events:** 200
- **Elapsed:** 0.748 s
- **Throughput:** 267.5 events/s
- **Latency:** mean 33.91 ms | p50 30.12 ms | p95 49.04 ms | p99 97.71 ms

### End-to-End Delivery (`events.created_at` → `delivery_attempts.attempted_at`)

- **Delivered (`200 OK`):** 200 / 200
- **Signature verification failures:** 0
- **Duplicate deliveries:** 0
- **Total elapsed (first ingest → 200th delivery):** 0.801 s
- **End-to-end throughput:** 249.8 deliveries/s
- **Latency:** mean 90.06 ms | p50 90.79 ms | p95 124.19 ms | p99 141.66 ms

## Notes & Caveats

- These figures are **local single-machine loopback measurements** using a Python `urllib` load generator (which opens a fresh TCP connection per request without HTTP keep-alive), so ingestion latency includes per-request TCP setup overhead.
- End-to-end delivery latency is bounded below by `POLL_INTERVAL` (`50ms`), because workers poll PostgreSQL rather than using `LISTEN/NOTIFY` or a push stream.
- Re-run with chaos flags on `cmd/mockreceiver` (e.g., `-fail-500-rate 0.2 -fail-429-rate 0.1 -min-delay 10ms -max-delay 150ms`) to measure retry and tail-latency behavior under degraded downstream endpoints.
