# CertiScholar Communications & Notification Service (Golang)

Internal email and SMS dispatch service for CertiScholar.
Governed by **CS-SRS-002 v3.2 (FR-10.1, §9.3, ADR-005)**.

## Responsibilities
- Asynchronous student notification delivery (application status changes, correction alerts, deadline reminders).
- SMS gateway integration (OTP, critical alerts) with idempotency keys.
- Report provider acceptance and failure to Core. Provider delivery callbacks enter through Core's webhook routes.
- Dispatch asynchronously from Redis without a direct connection to Core's database.

## Endpoints
- `GET /healthz` - Liveness probe
- `GET /readyz` - Readiness probe
- `POST /v1/notifications/email` - Send student email notification
- `POST /v1/notifications/sms` - Send instant SMS alert
- `GET /metrics` - Internal Prometheus metrics

## Local Run
```bash
go run ./cmd/server
# Server listens on port 8081
```

Copy `.env.example` and configure Redis, the Core control-plane URL, and at least one email provider. Set the same `INTERNAL_ENGINE_SECRET` in Core and Notify to a dedicated value. Use `NOTIFY_ALLOW_HTTP_ONLY=true` for local smoke tests that intentionally run without Redis.

## Dispatch recovery

- Production HTTP email intake requires a stable `outbox_id` UUID and always enqueues in Redis. A replay with the same content returns HTTP 202 without a second stream entry. Reuse with changed content returns HTTP 409. Explicit HTTP-only smoke mode can send directly when Redis is absent.

- Use Redis with persistence and eviction disabled for notification keys. Configure the dispatch stream, retry sets, and per-job keys on a Redis endpoint that supports multi-key Lua scripts. The scheduler retains Core status updates through outages and resumes after a lease expires if a scheduler stops mid-request.
- Accepted sends, retries, and terminal outcomes persist their Core callback with the dispatch acknowledgment. Provider timeouts, uncertain provider responses, and interrupted sends are routed to `RECONCILE_STREAM` for review. Use the outbox ID to correlate Core records with provider activity and confirm the outcome before authorizing any resend.
- A configured SMS gateway must support caller-supplied idempotency keys. Supply a stable `idempotency_key` for a given message and reuse it when retrying.
- For AT-FR-033, verify delivery and provider receipts in staging. Include a temporary Core outage, scheduler restart while a status update is leased, and an uncertain provider response. Capture the resulting outbox state, retry metrics, and reconciliation entry.
