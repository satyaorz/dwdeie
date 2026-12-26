# DWDEIE — Distributed Webhook Delivery & Event Ingestion Engine

A Go backend engine for reliable, asynchronous webhook ingestion and delivery backed by PostgreSQL and Redis.

## Architecture

```text
Client ──POST /events──▶ API (cmd/api)
                            │  single ACID tx (transactional outbox)
                            ▼
                        PostgreSQL (events + deliveries)
                            ▲
                            │  FOR UPDATE SKIP LOCKED + visibility timeout (locked_until)
                            ▼
                     Worker Pool (cmd/worker)
                      ├─ Redis per-endpoint concurrency semaphore (Lua ZSET)
                      ├─ Redis circuit breaker (consecutive failure cooldown)
                      ├─ SSRF-safe HTTP dialer (blocks private/loopback/metadata IPs)
                      ├─ Stripe-style HMAC-SHA256 signing (t=<unix>,v1=<hex>)
                      ├─ Exponential backoff + equal jitter retries
                      └─ Zombie reaper (reclaims expired in_flight leases)
                            │
                            ▼
                     Subscriber URL / cmd/mockreceiver
```

## Key Features

- **Durable ingestion & idempotency:** `POST /events` writes the event and fans out `pending` deliveries inside one PostgreSQL transaction, guarded by `UNIQUE (tenant_id, idempotency_key)`.
- **Zero-contention Postgres queueing:** Workers claim disjoint batches using `FOR UPDATE SKIP LOCKED` backed by partial indexes (`WHERE status = 'pending'`).
- **Crash recovery (visibility timeouts):** Stuck `in_flight` rows whose `locked_until` expired are reclaimed automatically; state updates guard with `WHERE status = 'in_flight'` so stale zombie workers cannot overwrite newer attempts.
- **Noisy-neighbor isolation & circuit breaker:** Redis sorted-set semaphores (atomic Lua script with expiring slot tokens) cap concurrent requests per endpoint; consecutive failures trip an open cooldown circuit breaker.
- **SSRF protection:** Validates URLs at registration time and resolves/validates every IP at dial time (defeating DNS rebinding), blocks RFC1918/loopback/link-local/CGNAT/IPv4-mapped IPv6 ranges, and disables HTTP redirects.
- **Cryptographic signing:** `X-Webhook-Signature: t=<unix>,v1=<hmac_sha256(timestamp.payload)>` with constant-time verification (`hmac.Equal`) and a 5-minute replay tolerance.
- **Dead Letter Queue (DLQ) & replay:** Permanent `4xx` errors (excluding `408`/`429`) or exhausted retries move to `failed_dlq` with full `delivery_attempts` audit logs and `POST /deliveries/{id}/replay`.
- **Observability:** Prometheus metrics exposed on `/metrics` (API `:8080`, worker `:9091`).

## Repository Layout

- `cmd/api/` — HTTP ingestion, inspection, replay, health/readiness, and metrics server
- `cmd/worker/` — Dispatcher, concurrent worker pool, and zombie reaper
- `cmd/mockreceiver/` — Chaos mock receiver (configurable latency, `500`/`429`/`400`, HMAC verification, duplicate detection)
- `migrations/001_init.sql` — PostgreSQL schema (`endpoints`, `events`, `deliveries`, `delivery_attempts`) and partial indexes
- `internal/config/` — Environment configuration
- `internal/db/` — `pgxpool` connection setup and migration helper
- `internal/models/` — Domain structs and status constants
- `internal/store/` — PostgreSQL transactional outbox, `SKIP LOCKED` claim, attempt audit logging, reaper, replay
- `internal/signing/` — HMAC-SHA256 signing and verification
- `internal/security/` — SSRF-safe URL validation and HTTP `DialContext`
- `internal/retry/` — Status classification and exponential backoff with equal jitter
- `internal/limiter/` — Redis Lua concurrency semaphore and circuit breaker
- `internal/metrics/` — Prometheus collectors
- `internal/api/` — `net/http` handlers and validation
- `internal/worker/` — Worker pool, dispatcher, and reaper

## Quickstart

1. Start PostgreSQL and Redis:
   ```bash
   docker compose up -d
   docker compose ps
   ```
2. Apply schema migration:
   ```bash
   make migrate
   ```
3. Run the chaos mock receiver, API, and worker in separate terminals:
   ```bash
   make run-mock
   make run-api
   make run-worker
   ```
   *(Local dev uses `ALLOW_PRIVATE_URLS=true` so the worker can deliver to `127.0.0.1:9090`. Keep it `false` in production.)*

4. Register an endpoint and send an event:
   ```bash
   curl -s -X POST http://localhost:8080/endpoints \
     -H 'Content-Type: application/json' \
     -d '{"tenant_id":"shopx","url":"http://127.0.0.1:9090/webhook","event_types":["payment.succeeded"],"max_concurrency":5}'

   curl -i -X POST http://localhost:8080/events \
     -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: pay_001' \
     -d '{"tenant_id":"shopx","event_type":"payment.succeeded","payload":{"amount":4999,"currency":"INR"}}'
   ```

5. Check delivery status, attempt history, and replay DLQ items:
   ```bash
   curl -s http://localhost:8080/deliveries
   curl -s http://localhost:8080/deliveries/<delivery_id>
   curl -s -X POST http://localhost:8080/deliveries/<delivery_id>/replay
   curl -s http://localhost:9090/stats
   ```

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Liveness check |
| `GET` | `/ready` | Readiness check (pings PostgreSQL and Redis) |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/endpoints` | Register a subscriber webhook endpoint (`secret_key` returned once) |
| `GET` | `/endpoints?tenant_id=...` | List endpoints (secrets omitted) |
| `POST` | `/events` | Ingest event with `Idempotency-Key` (`202` new, `200` deduplicated) |
| `GET` | `/deliveries?status=...&limit=...` | List deliveries |
| `GET` | `/deliveries/{id}` | Inspect delivery and full `delivery_attempts` audit log |
| `POST` | `/deliveries/{id}/replay` | Replay a `failed_dlq` delivery |

## Tests & Benchmarks

```bash
go test -race ./...
```

See [BENCHMARKS.md](BENCHMARKS.md) for measured local throughput and latency numbers.
