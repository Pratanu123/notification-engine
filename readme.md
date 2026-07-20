# Notification Engine

Multi-channel notification delivery (SMS, WhatsApp, Email) with per-channel vendor failover, circuit breakers, async retries, a dead-letter queue, and a pre-provisioned Grafana dashboard.

## Features

- **Multi-channel fan-out**: concurrent SMS / WhatsApp / Email dispatch
- **Per-channel vendor failover**: sequential or fan-out race within each channel
- **Circuit breakers**: per-vendor Closed / Open / Half-Open; Open vendors are skipped instantly
- **Retry queue**: Redis sorted set with exponential backoff + jitter and a worker pool
- **Dead-letter queue**: exhausted retries land in Postgres; replay via API
- **Observability**: Prometheus `/metrics` + Grafana dashboard (auto-provisioned)
- **Mock vendors**: tunable failure rates and latency via env vars

## Quick start

```bash
cp .env.example .env
docker compose up --build
```

This starts Postgres, Redis, the app, Prometheus, and Grafana together.

| Service | URL |
|---------|-----|
| API | http://localhost:8080 |
| Metrics | http://localhost:8080/metrics |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (`admin` / `admin` from `.env.example`) |

Local-only (app on host):

```bash
docker compose up -d postgres redis
go run ./cmd/server
```

## API

| Method | Path | Description |
|--------|------|-------------|
| POST | `/notify` | Submit notification (`channels` / `channel`, optional `priority`, `idempotency_key`) |
| GET | `/notify/{id}` | Per-channel status incl. `retry_count`, `in_retry_queue`, `in_dlq` |
| GET | `/internal/breakers` | Circuit breaker state per vendor |
| GET | `/dlq` | List dead-lettered entries |
| POST | `/dlq/{id}/replay` | Re-queue a DLQ entry into the retry queue |
| GET | `/metrics` | Prometheus metrics |
| GET | `/health` | Liveness |

## Observability

Grafana opens on the **Notification Engine — Resilience** home dashboard (no manual setup).

### Panels

| Row | Panels | What they show |
|-----|--------|----------------|
| 1 | Request rate / dispatch latency | `notify_requests_total` by channel+priority rate; `notify_dispatch_duration_seconds` p95/avg by channel |
| 2 | Circuit breaker state | State timeline + gauges: **0=closed, 1=half_open, 2=open** per vendor (updates every scrape ≈5s) |
| 3 | Vendor outcomes | Success/failure bars and donut from `vendor_calls_total` |
| 4 | Retry & DLQ | `retry_queue_depth`, retry attempt rate, `dlq_size`, `dlq_entries_total` |

### Metrics

- `notify_requests_total{channel,priority}`
- `notify_dispatch_duration_seconds{channel}`
- `vendor_calls_total{vendor,result}` / `vendor_call_duration_seconds{vendor}`
- `circuit_breaker_state{vendor}` — set on every state change (not polled)
- `retry_queue_depth` / `retry_attempts_total{channel}`
- `dlq_size` / `dlq_entries_total` (cumulative; does not decrease on replay)

### Live demo script

1. Set in `.env` (or compose env):
   ```bash
   BREAKER_FAILURE_THRESHOLD=3
   BREAKER_COOLDOWN=30s
   MOCK_SMS_VENDOR_A_FAILURE_RATE=1.0
   MOCK_SMS_VENDOR_B_FAILURE_RATE=0
   ```
2. `docker compose up --build`
3. Open http://localhost:3000 — home dashboard is already loaded
4. Send a few critical SMS messages:
   ```bash
   for i in 1 2 3 4 5; do
     curl -s -X POST http://localhost:8080/notify \
       -H 'Content-Type: application/json' \
       -d '{"channel":"sms","priority":"critical","to":"+1555","message":"trip-'"$i"'"}'
     echo
   done
   ```
5. Within ~5 seconds the **Circuit breaker state** panel flips `MockSmsVendorA` to **Open** (red)
6. Lower the failure rate / restart with `MOCK_SMS_VENDOR_A_FAILURE_RATE=0`, wait for cooldown → Half-Open trial → Closed (green)

## Tests

```bash
go test ./... -race -cover
# or
make test-race
```

Unit tests use in-memory fakes (no Redis/Postgres). Optional deps: `make integration-deps`.

## Layout

```
cmd/server/main.go
internal/api/           HTTP handlers
internal/breaker/       circuit breaker (Closed/Open/Half-Open)
internal/notify/        multi-channel dispatch + breaker wrapping
internal/queue/         Redis retry queue + worker pool
internal/service/       dispatch → retry → DLQ orchestration
internal/metrics/       Prometheus instruments
internal/vendors/{sms,whatsapp,email}/
internal/store/         Postgres persistence
deploy/prometheus/      scrape config (5s interval)
deploy/grafana/         pre-provisioned datasource + dashboard
migrations/
```

> Note: packages live under `internal/vendors/` (plural). Go reserves the directory name `vendor` for module vendoring.
