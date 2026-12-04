# CertiScholar Notifications Service (`certischolar-notify`)

[![Language: Go 1.23](https://img.shields.io/badge/Go-1.23-00add8?style=for-the-badge&logo=go&logoColor=white)](https://go.dev/)
[![Queue: Redis Streams](https://img.shields.io/badge/Broker-Redis_Streams-dc2626?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![Governance](https://img.shields.io/badge/Spec-CS--SRS--002_FR--10.1-2563eb?style=for-the-badge)](https://github.com/SekhSujonHaque2005/certischolar-core/blob/main/BACKEND_ACCEPTANCE.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)

`certischolar-notify` is the decoupled asynchronous **Communications & Notification Dispatcher** for CertiScholar (**CS-SRS-002 v3.2 FR-10.1, §9.3, ADR-005**). Written in Go, it drains outbound email and SMS jobs from Redis Streams without connecting directly to Core's PostgreSQL database, routes traffic across redundant email providers (Brevo, Mailjet, Resend), persists idempotent dispatch outcomes, and handles retries, dead-letter queues, and reconciliation callbacks cleanly.

---

## Table of Contents

- [Why This Service Exists](#why-this-service-exists)
- [Dispatch Architecture](#dispatch-architecture)
- [Endpoints](#endpoints)
- [Dispatch Recovery and Reliability](#dispatch-recovery-and-reliability)
- [Technology Stack](#technology-stack)
- [Quick Start](#quick-start)
- [Environment Variables](#environment-variables)
- [Project Structure](#project-structure)
- [Verification](#verification)
- [Contributing](#contributing)
- [License](#license)

---

## Why This Service Exists

Verification emails (such as 8-character staff invite codes, onboarding re-upload grants, and award notices) must never block synchronous HTTP API requests or drop messages silently when an SMTP/API provider stalls. Separating notifications into an isolated Go worker with Redis Streams, exponential retry sets, and multi-provider failover protects Core request latency while guaranteeing full delivery auditability.

---

## Dispatch Architecture

```mermaid
flowchart LR
    Core["certischolar-core"] -->|Enqueue with outbox_id| Redis[("Redis Streams & Delayed ZSET")]
    Core -->|Fallback HTTP Intake| Notify["certischolar-notify (:8081)"]
    Redis --> Workers["Go Concurrent Consumer Group"]
    Workers -->|Priority Failover| Providers["Brevo / Mailjet / Resend / SMS"]
    Workers -->|Uncertain / Timeout| Reconcile["RECONCILE_STREAM & DLQ_STREAM"]
    Workers -->|Signed Status Callback| Core
```

---

## Endpoints

| Endpoint | Purpose |
| :--- | :--- |
| `GET /healthz` | Liveness probe |
| `GET /readyz` | Readiness probe (Redis + Core check) |
| `POST /v1/notifications/email` | Idempotent email dispatch intake (`outbox_id` UUID required in Redis mode) |
| `POST /v1/notifications/sms` | SMS gateway dispatch with caller `idempotency_key` |
| `GET /metrics` | Internal Prometheus operational metrics |

---

## Dispatch Recovery and Reliability

- **Idempotent Intake**: Production HTTP email intake requires a stable `outbox_id` UUID and enqueues into Redis Streams. Exact replays return `HTTP 202` without duplicating stream entries; mismatched content for an existing `outbox_id` returns `HTTP 409`. Local smoke tests without Redis can enable `NOTIFY_ALLOW_HTTP_ONLY=true`.
- **Redis Durability**: Configure Redis with persistence enabled and eviction disabled (`noeviction`) on notification keys, supporting multi-key Lua scripts for leases and retry sets.
- **Leased Core Status Callbacks**: Worker restarts or Core downtime retain delivery acknowledgments via `STATUS_RETRY_ZSET` and lease expiry.
- **Reconciliation (`RECONCILE_STREAM`)**: Uncertain provider responses, timeouts, or interrupted writes route to `RECONCILE_STREAM` correlated by `outbox_id` so operators inspect provider receipts before triggering any manual resend.
- **Staging Verification (`AT-FR-033`)**: Verify delivery under temporary Core outage, mid-lease restart, and uncertain provider responses before production cutover.

---

## Technology Stack

| Layer | Technology |
| :--- | :--- |
| Runtime & Concurrency | Go 1.23, worker pool consumer group |
| Queue & Testing | Redis 7 Streams / ZSET / Lua scripts, `miniredis/v2` |
| Delivery Providers | Brevo API, Mailjet API, Resend API, configurable SMS webhook |

---

## Quick Start

```bash
cp .env.example .env
# Local smoke test without Redis:
NOTIFY_ALLOW_HTTP_ONLY=true go run ./cmd/server
```
Server listens on `http://127.0.0.1:8081`. Set matching `INTERNAL_ENGINE_SECRET` in both `certischolar-core` and `certischolar-notify` for authenticated dispatch and callbacks.

---

## Environment Variables

| Category | Key Variables |
| :--- | :--- |
| Runtime & Core | `HTTP_PORT`, `NOTIFY_ALLOW_HTTP_ONLY`, `REDIS_URL`, `CORE_INTERNAL_URL`, `INTERNAL_ENGINE_SECRET` |
| Redis Streams & Tuning | `STREAM_NAME`, `CONSUMER_GROUP`, `CONSUMER_NAME`, `DELAYED_ZSET`, `STATUS_RETRY_ZSET`, `DLQ_STREAM`, `RECONCILE_STREAM`, `KEY_PREFIX`, `CONCURRENCY`, `MAX_RETRIES`, `BATCH_SIZE` |
| Timers & Locks | `DISPATCH_LOCK_TTL`, `HTTP_WRITE_TIMEOUT`, `REDIS_PERSIST_TIMEOUT`, `STREAM_BLOCK_DURATION`, `AUTOCLAIM_INTERVAL`, `SCHEDULER_POLL_INTERVAL`, `OUTBOX_REPLAY_INTERVAL` |
| Email Providers | `FROM_EMAIL`, `FROM_NAME`, `BREVO_API_KEY` / `BREVO_FROM_*`, `MAILJET_API_KEY` / `MAILJET_SECRET_KEY` / `MAILJET_FROM_*`, `RESEND_API_KEY` / `RESEND_FROM_*` |
| SMS Gateway | `SMS_WEBHOOK_URL`, `SMS_API_KEY`, `SMS_SIMULATE`, `REQUIRE_SMS_GATEWAY` |

---

## Project Structure

```text
certischolar-notify/
├── cmd/                    # Service entrypoint
├── internal/               # Redis Stream scheduler, retry loops, Core callbacks
├── providers/              # Brevo, Mailjet, Resend, and SMS adapters
├── Dockerfile              # Non-root production container build
├── .env.example            # Full queue and provider configuration template
└── go.mod                  # Go 1.23 dependencies
```

---

## Verification

```bash
go test ./...
```

---

## Contributing

1. Ensure every new provider adapter preserves idempotency and surfaces uncertain timeouts to `RECONCILE_STREAM` rather than blindly retrying non-idempotent sends.
2. Run `go test ./...` before opening a Pull Request.
3. Never commit API keys, webhook secrets, or real recipient addresses in fixtures.

---

## License

Released under the [MIT License](LICENSE). See the root [CertiScholar Workspace README](https://github.com/SekhSujonHaque2005/workspace-CertiScholar-) for sibling services.
