# Notification Engine

Multi-channel notification delivery (SMS, WhatsApp, Email) with per-channel vendor failover, circuit breakers, async retries, and a dead-letter queue.

## Features

- **Multi-channel fan-out**: concurrent SMS / WhatsApp / Email dispatch
- **Per-channel vendor failover**: sequential or fan-out race within each channel
- **Circuit breakers**: per-vendor Closed / Open / Half-Open; Open vendors are skipped instantly
- **Retry queue**: Redis sorted set with exponential backoff + jitter and a worker pool
- **Dead-letter queue**: exhausted retries land in Postgres; replay via API
- **Prometheus metrics**: `/metrics` for breakers, queue depth, DLQ size, deliveries
- **Mock vendors**: tunable failure rates and latency via env vars

## Quick start

```bash
cp .env.example .env
docker compose up -d          # Postgres + Redis
go run ./cmd/server
```

## API

| Method | Path | Description |
|--------|------|-------------|
| POST | `/notify` | Submit notification (`channels` list or singular `channel`) |
| GET | `/notify/{id}` | Per-channel status incl. `retry_count`, `in_retry_queue`, `in_dlq` |
| GET | `/internal/breakers` | Circuit breaker state per vendor |
| GET | `/dlq` | List dead-lettered entries |
| POST | `/dlq/{id}/replay` | Re-queue a DLQ entry into the retry queue |
| GET | `/metrics` | Prometheus metrics |
| GET | `/health` | Liveness |

## Resilience demo

Trip MockSmsVendorA, watch fallback skip it, then exhaust retries into DLQ:

```bash
# .env
BREAKER_FAILURE_THRESHOLD=3
BREAKER_COOLDOWN=30s
RETRY_MAX_ATTEMPTS=3
RETRY_BASE_DELAY=200ms
RETRY_MAX_DELAY=1s
MOCK_SMS_VENDOR_A_FAILURE_RATE=1.0
MOCK_SMS_VENDOR_A_LATENCY_MIN_MS=50
MOCK_SMS_VENDOR_A_LATENCY_MAX_MS=80
MOCK_SMS_VENDOR_B_FAILURE_RATE=0
```

```bash
# trip breaker on A, then fall back to B
for i in 1 2 3 4; do
  curl -s -X POST http://localhost:8080/notify \
    -H 'Content-Type: application/json' \
    -d '{"channel":"sms","to":"+1555","message":"trip"}'
  echo
done
curl -s http://localhost:8080/internal/breakers | jq .
```

Force both SMS vendors to fail to populate the DLQ, then replay:

```bash
# set MOCK_SMS_VENDOR_B_FAILURE_RATE=1.0 and restart
ID=$(curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{"channel":"sms","to":"+1555","message":"dlq me"}' | jq -r .id)
sleep 3
curl -s http://localhost:8080/notify/$ID | jq .
curl -s http://localhost:8080/dlq | jq .
curl -s -X POST http://localhost:8080/dlq/<dlq-id>/replay | jq .
```

## Tests

Unit tests use in-memory fakes (no Redis/Postgres required):

```bash
go test ./... -race -cover
# or
make test-race
```

Coverage report:

```bash
make cover
```

Optional integration dependencies:

```bash
make integration-deps   # docker compose up -d (Postgres + Redis)
```

Test layout:

```
internal/breaker/breaker_test.go   # injectable clock, Open skip, Half-Open, -race
internal/queue/retry_test.go       # backoff/jitter, DLQ routing, graceful shutdown
internal/notify/dispatch_test.go   # fan-out cancel, sequential, multi-channel isolation, idempotency
internal/api/handlers_test.go      # 202 immediate, GET breakdown, DLQ replay, breakers
```

```
cmd/server/main.go
internal/api/           HTTP handlers
internal/breaker/       circuit breaker (Closed/Open/Half-Open)
internal/dispatch/      multi-channel + per-vendor breaker wrapping
internal/queue/         Redis retry queue + worker pool
internal/service/       dispatch → retry → DLQ orchestration
internal/metrics/       Prometheus instruments
internal/vendors/{sms,whatsapp,email}/
internal/store/         Postgres (notifications, channel_results, dlq_entries)
migrations/
```

> Note: packages live under `internal/vendors/` (plural). Go reserves the directory name `vendor` for module vendoring.
