# Notification Engine

Multi-channel notification delivery (SMS, WhatsApp, Email) with per-channel vendor failover and independent concurrent channel dispatch.

## Features

- **Multi-channel fan-out**: `POST /notify` accepts `channels: ["sms","whatsapp","email"]` and dispatches all channels concurrently
- **Per-channel vendor logic**: each channel has its own vendors and runs sequential failover or fan-out race independently
- **Isolation**: one channel failing or running slow does not cancel or block the others
- **Aggregate status**: `delivered` / `partially_delivered` / `failed`
- **Postgres**: results stored per channel per notification
- **Mock vendors**: tunable failure rates and latency via env vars (great for live demos)

## Quick start

```bash
cp .env.example .env
docker compose up -d          # Postgres
go run ./cmd/server
```

Or with local Postgres:

```bash
export DATABASE_URL='postgres://notify:notify@localhost:5432/notification_engine?sslmode=disable'
go run ./cmd/server
```

## API

### Submit a notification

```bash
curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{
    "channels": ["sms", "whatsapp", "email"],
    "to": "+15551234567",
    "message": "Hello from the notification engine",
    "mode": "sequential"
  }'
```

Backward compatible single-channel form:

```bash
curl -s -X POST http://localhost:8080/notify \
  -H 'Content-Type: application/json' \
  -d '{"channel":"sms","to":"+15551234567","message":"hi"}'
```

### Get status (per-channel breakdown)

```bash
curl -s http://localhost:8080/notify/<id>
```

Example `partially_delivered` response:

```json
{
  "id": "...",
  "overall_status": "partially_delivered",
  "channels": {
    "sms": { "status": "delivered", "vendor": "MockSmsVendorA", "attempts": [...] },
    "whatsapp": { "status": "failed", "attempts": [...] },
    "email": { "status": "delivered", "vendor": "MockEmailVendorB", "attempts": [...] }
  }
}
```

## Demo: force partial delivery

In `.env`, set WhatsApp vendors to always fail:

```bash
MOCK_WA_VENDOR_A_FAILURE_RATE=1.0
MOCK_WA_VENDOR_B_FAILURE_RATE=1.0
```

Restart the server, submit to all three channels, then `GET /notify/{id}` — overall status should be `partially_delivered`.

## Layout

```
cmd/server/main.go
internal/api/           HTTP handlers
internal/dispatch/      multi-channel orchestration + per-channel fan-out/sequential
internal/vendors/
  sms/                  MockSmsVendorA / MockSmsVendorB
  whatsapp/             MockWaVendorA / MockWaVendorB
  email/                MockEmailVendorA / MockEmailVendorB
internal/store/         Postgres persistence
migrations/             schema (notifications + channel_results)
```

> Note: the channel vendor packages live under `internal/vendors/` (plural). Go reserves the directory name `vendor` for module vendoring, so that path cannot be used for application packages.