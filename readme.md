# Notification Engine

A resilient multi-vendor, multi-channel notification delivery system in Go, with circuit breakers, retry queues, and live observability, running entirely locally.

## Problem

Products need to deliver SMS, WhatsApp, and Email reliably even when third-party vendors flake out, rate-limit, or go dark for minutes at a time. Blindly retrying a dead vendor burns latency and money; silently dropping messages is worse. Operators need automatic failover within a channel, isolation across channels so one outage doesn't cancel the others, and a clear path from "still trying" to "human needs to look at this" — with dashboards that show breaker state and queue depth as it happens, not after the incident write-up.

## Architecture

```mermaid
flowchart TB
  Client([Client]) -->|POST /notify| API[HTTP API]

  API -->|goroutine per channel| SMS
  API -->|goroutine per channel| WA
  API -->|goroutine per channel| EMAIL

  subgraph channels ["Channels — independent, no cross-cancellation"]
    direction LR

    subgraph SMS["SMS"]
      SDisp{mode?}
      SDisp -->|fanout| SF[Race vendors<br/>first success cancels rest]
      SDisp -->|sequential| SS[Try A → B on failure]
      SF --> SCB
      SS --> SCB
      SCB[Circuit breaker<br/>per vendor]
    end

    subgraph WA["WhatsApp"]
      WDisp{mode?}
      WDisp -->|fanout| WF[Race vendors]
      WDisp -->|sequential| WS[Try A → B]
      WF --> WCB
      WS --> WCB
      WCB[Circuit breaker<br/>per vendor]
    end

    subgraph EMAIL["Email"]
      EDisp{mode?}
      EDisp -->|fanout| EF[Race vendors]
      EDisp -->|sequential| ES[Try A → B]
      EF --> ECB
      ES --> ECB
      ECB[Circuit breaker<br/>per vendor]
    end
  end

  SCB -->|success| PG[(Postgres<br/>channel_results)]
  WCB -->|success| PG
  ECB -->|success| PG

  SCB -->|channel exhausted| RQ
  WCB -->|channel exhausted| RQ
  ECB -->|channel exhausted| RQ

  RQ[(Redis ZSET<br/>retry queue)] -->|due items| Workers[Worker pool<br/>exp backoff + jitter]
  Workers -->|still failing| RQ
  Workers -->|max retries| DLQ[(Postgres DLQ)]
  DLQ -->|POST /dlq/id/replay| RQ
  Workers -->|success| PG

  App[App /metrics] -.->|scrape 5s| Prom[Prometheus]
  Prom --> Graf[Grafana dashboard]
```

Channels never share a cancellable context for outcomes: each runs under `sync.WaitGroup` with its own vendor logic. A WhatsApp failure cannot cancel an in-flight Email send.

## Quickstart

```bash
git clone https://github.com/Pratanu123/notification-engine.git
cd notification-engine
cp .env.example .env
docker compose up --build
```

| Service | URL |
|---------|-----|
| API | http://localhost:8080 |
| Grafana | http://localhost:3000 (`admin` / `admin`) |
| Prometheus | http://localhost:9090 |

Mock vendors ship with low random failure rates (roughly 3–20%) so the happy path usually works. To force demos, override env vars and recreate the app:

```bash
# trip MockSmsVendorA hard
MOCK_SMS_VENDOR_A_FAILURE_RATE=1.0 BREAKER_FAILURE_THRESHOLD=3 docker compose up --build -d app
```

Each channel has two vendors (`…VendorA` / `…VendorB`) with independent `*_FAILURE_RATE` and latency range knobs in `.env.example`.

App-only (Postgres + Redis already up):

```bash
docker compose up -d postgres redis
go run ./cmd/server
```

## Demo script

Assumes `docker compose up --build` is running and `jq` is available.

### 1. Normal message — sequential fallback

Vendor A is tried first; on failure the engine moves to B without racing both.

```bash
curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{
    "channels": ["sms"],
    "mode": "sequential",
    "priority": "normal",
    "to": "+15551234567",
    "message": "sequential fallback demo"
  }' | jq .
```

Poll until settled:

```bash
ID=<id from response>
curl -s "http://localhost:8080/notify/$ID" | jq '.channels.sms'
```

Expect `attempts` ordered A then (only if needed) B, and `vendor` set to whoever succeeded. Remaining vendors after the first success are never called.

### 2. Critical-style message — fan-out + cancellation

Race all vendors for the channel; first success wins and cancels the rest via `context` cancellation.

```bash
curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{
    "channels": ["sms", "email"],
    "mode": "fanout",
    "priority": "critical",
    "to": "+15551234567",
    "message": "fan-out race demo"
  }' | jq .
```

In `GET /notify/{id}`, the winning vendor is recorded; slower peers typically show a cancelled / incomplete attempt rather than a full success. Channels still complete independently — Email does not wait on SMS.

### 3. Trip a circuit breaker (watch Grafana)

Open http://localhost:3000 — home dashboard is already **Notification Engine — Resilience**. Focus on **Circuit breaker state per vendor**.

Force Vendor A to always fail and lower the trip threshold:

```bash
# in .env (or compose environment), then recreate app:
BREAKER_FAILURE_THRESHOLD=3
BREAKER_COOLDOWN=30s
MOCK_SMS_VENDOR_A_FAILURE_RATE=1.0
MOCK_SMS_VENDOR_B_FAILURE_RATE=0
```

```bash
docker compose up --build -d app

for i in 1 2 3 4 5; do
  curl -s -X POST http://localhost:8080/notify \
    -H 'Content-Type: application/json' \
    -d "{\"channel\":\"sms\",\"priority\":\"critical\",\"mode\":\"sequential\",\"to\":\"+1555\",\"message\":\"trip-$i\"}"
  echo
  sleep 0.2
done

curl -s http://localhost:8080/internal/breakers | jq '.breakers[] | select(.vendor|test("Sms"))'
curl -s http://localhost:8080/metrics | grep 'circuit_breaker_state{vendor="MockSms'
```

Within one Prometheus scrape (~5s) the Grafana timeline should flip `MockSmsVendorA` to **Open** (red / value `2`). Subsequent SMS dispatches skip A immediately (`skipped: true`, `latency_ms: 0`) and succeed on B.

### 4. Land a message in the DLQ

Fail both SMS vendors and keep retries short:

```bash
MOCK_SMS_VENDOR_A_FAILURE_RATE=1.0
MOCK_SMS_VENDOR_B_FAILURE_RATE=1.0
RETRY_MAX_ATTEMPTS=3
RETRY_BASE_DELAY=200ms
RETRY_MAX_DELAY=500ms
```

```bash
docker compose up --build -d app

ID=$(curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{"channel":"sms","to":"+15551112222","message":"dlq please"}' | jq -r .id)

# wait for retries to exhaust
sleep 3
curl -s "http://localhost:8080/notify/$ID" | jq '.channels.sms | {status, retry_count, in_dlq, in_retry_queue}'
curl -s http://localhost:8080/dlq | jq '.entries[0] | {id, failure_reason, replayed}'
```

Expect `in_dlq: true`, `retry_count` at the max, and a DLQ row with `failure_reason` like `exhausted 3 retries`.

### 5. Replay from DLQ

Restore a healthy vendor, then replay:

```bash
MOCK_SMS_VENDOR_A_FAILURE_RATE=0
MOCK_SMS_VENDOR_B_FAILURE_RATE=0
docker compose up --build -d app

DLQ_ID=$(curl -s http://localhost:8080/dlq | jq -r '.entries[0].id')
curl -s -X POST "http://localhost:8080/dlq/$DLQ_ID/replay" | jq .
sleep 1
curl -s "http://localhost:8080/notify/$ID" | jq '.channels.sms | {status, vendor, in_dlq}'
```

Expect `status: "delivered"` and `in_dlq: false`. Attempt history retains the earlier failures plus the successful replay send.

### 6. Breaker recovery to Closed

With Vendor A healthy again, wait out `BREAKER_COOLDOWN` (default 30s). The breaker moves to Half-Open, admits one trial, and on success returns to Closed (`circuit_breaker_state=0`). Send another SMS and confirm A is eligible again; Grafana should show the green / closed state within a scrape interval.

```bash
# after cooldown + a successful send
curl -s http://localhost:8080/metrics | grep 'circuit_breaker_state{vendor="MockSmsVendorA"}'
```

## API reference

| Method | Path | Purpose |
|--------|------|---------|
| `POST` | `/notify` | Accept a notification (`channels` or `channel`, `mode`, `priority`, optional `idempotency_key`); returns `202` with tracking id immediately |
| `GET` | `/notify/{id}` | Per-channel breakdown: status, vendor, attempts, `retry_count`, `in_retry_queue`, `in_dlq` |
| `GET` | `/dlq` | List dead-lettered channel deliveries |
| `POST` | `/dlq/{id}/replay` | Re-queue a DLQ entry into the retry workers |
| `GET` | `/internal/breakers` | Per-vendor breaker snapshot (state, consecutive failures, cooldown) |
| `GET` | `/metrics` | Prometheus exposition |
| `GET` | `/health` | Process liveness |

## Observability

- **Grafana**: http://localhost:3000 — provisioned as the org home dashboard (no manual import)
- **Prometheus**: http://localhost:9090 — scrapes `app:8080/metrics` every **5s**

| Panel row | Shows |
|-----------|--------|
| Request rate & latency | `notify_requests_total` by channel; `notify_dispatch_duration_seconds` p95/avg |
| Circuit breakers | State timeline + gauges: `0=closed`, `1=half_open`, `2=open` per vendor (the live demo panel) |
| Vendor outcomes | `vendor_calls_total` success/failure bars and donut |
| Retry & DLQ | `retry_queue_depth`, retry attempt rate, `dlq_size`, cumulative `dlq_entries_total` |

Breaker gauge values are written on state transitions (not on a timer); the dashboard lag is bounded by the scrape interval.

## Design decisions

### Per-channel independence

SMS, WhatsApp, and Email are separate delivery problems that share a request, not a fate. The API fans out with one goroutine per channel and a `WaitGroup`; sibling results are merged only after all finish. No channel cancels another's context when it fails. That guarantees a slow or dead WhatsApp path cannot abort Email mid-send — the property the multi-channel isolation tests assert explicitly.

### Circuit breaker instead of blind retries

Once a vendor has failed consecutively past the threshold, further calls are almost certainly wasted latency. The breaker short-circuits Open vendors (`Allow() == false`) so sequential failover moves to the next vendor immediately and fan-out does not wait on a known-bad peer. Half-Open admits a single trial after cooldown so recovery is probed without a stampede.

### Exponential backoff with jitter

Retries after a full channel miss use `base * 2^(attempt-1) + jitter`, capped at a max delay, scored into a Redis sorted set by next-run time. Fixed intervals align workers across instances and amplify load on a recovering vendor; jitter spreads reclaim pressure. Caps prevent unbounded sleep on a poison message that should go to the DLQ.

### Idempotency keys

Clients and our own retry path can submit the same logical notification more than once. `idempotency_key` on `POST /notify` returns the existing tracking id without starting a second dispatch. Without that, a client timeout followed by a retry — or a worker redelivery — would double-send a real SMS. Retries must be safe; keys make "at least once" intake compatible with "at most once" vendor side effects for the same key.

### DLQ with manual replay

Infinite retries hide poison payloads and burn worker capacity; silent drops hide customer-impacting failures. After `RETRY_MAX_ATTEMPTS`, the channel is persisted to `dlq_entries` with full attempt history. `POST /dlq/{id}/replay` is the human override: fix the vendor or content, then re-enter the retry queue deliberately. `dlq_entries_total` stays cumulative so replay does not erase that a failure existed.

### Concurrency primitives

- **Goroutines + WaitGroup**: channel fan-out and (within fanout mode) vendor races; completion is join-based, not timeout-based cancellation of siblings across channels.
- **Channels**: collect vendor outcomes in fan-out; buffered so senders never block the cancel path.
- **`context.Context`**: only cancels *losing vendors inside one channel's fan-out*, or honors parent shutdown — not other channels.
- **Atomics on the breaker**: consecutive failure counts and state transitions avoid a mutex on the hot `Allow`/`Record*` path; Half-Open uses a CAS-style single-flight slot so exactly one trial gets through.
- **Redis ZSET + worker pool**: durable retry schedule; workers stop claiming on SIGTERM but finish in-flight handlers under a detached context so shutdown does not drop mid-retry work.

## What I'd do differently at scale

- Replace in-process retry workers with a durable shared queue (SQS, Kafka, NATS JetStream) so multiple app replicas compete for retries without sticky in-memory ownership.
- Persist breaker state (Redis/etcd) and share it across replicas; today each process has its own breaker view, which is fine for a single instance and wrong for a fleet.
- Add cost- and SLA-aware vendor routing (prefer cheaper/faster vendors when breakers are closed; pin critical traffic to higher-SLA contracts).
- Enforce per-recipient rate limits across channels so a multi-channel blast cannot SMS + WhatsApp + Email the same user in a tight loop.
- Propagate a single trace id across channel goroutines and vendor calls (OpenTelemetry) so a `partially_delivered` notification is one trace, not three unrelated spans.

## Tech stack

| Layer | Choices |
|-------|---------|
| **Core** | Go 1.22, `net/http` ServeMux, goroutines / channels / `context` / `sync/atomic` |
| **Data** | Postgres (`notifications`, `channel_results`, `dlq_entries`), Redis sorted set retry queue |
| **Resilience** | Hand-rolled circuit breaker, exp-backoff+jitter retries, DLQ + replay, idempotency keys |
| **Observability** | `prometheus/client_golang`, Prometheus 5s scrape, Grafana provisioned dashboard |
| **Test** | `testing` + testify, in-memory store/queue fakes, `go test -race` |

## Running tests

```bash
go test ./... -race -cover
# or
make test-race
```

Unit tests use in-memory fakes — no Redis or Postgres required. A clean `-race` run means the breaker atomics, channel fan-out, and worker shutdown paths did not trip the race detector under concurrent stress. Coverage is concentrated on `internal/breaker`, `internal/notify`, `internal/queue`, and `internal/api`; Postgres/Redis adapters are intentionally thin and exercised by the compose stack instead.

## Resource notes

| Container | Role |
|-----------|------|
| `app` | Notification API + retry workers |
| `postgres` | Notification + DLQ persistence |
| `redis` | Retry schedule |
| `prometheus` | Metrics scrape/store |
| `grafana` | Dashboards |

Five containers for the full stack. On a laptop this is typically a few hundred MB of RAM combined; Grafana and Prometheus dominate.

Lighter subsets:

```bash
# functional API only
docker compose up -d postgres redis
go run ./cmd/server

# skip observability containers
docker compose up -d postgres redis app
```

Override failure rates and breaker thresholds via `.env` without rebuilding images when only env changes (`docker compose up -d app` after editing `.env`).
