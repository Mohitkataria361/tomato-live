# Tomato Live — Order Dispatch & Live Tracking Backend

Production-style hyperlocal food delivery backend for **order management, HMAC-verified payments, high-frequency rider location ingestion, race-safe async dispatch, realtime SSE tracking with ETA, and tool-grounded AI support**.

[![Live API](https://img.shields.io/badge/Live%20API-tomato--live--neck.onrender.com-2ea44f)](https://tomato-live-neck.onrender.com/health)
[![OpenAPI Docs](https://img.shields.io/badge/OpenAPI-%2Fdocs-0969da)](https://tomato-live-neck.onrender.com/docs)
[![Python](https://img.shields.io/badge/Python-3.12%20%7C%203.13-3776ab)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-async-009688)](https://fastapi.tiangolo.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20(Neon)-336791)](https://neon.tech/)
[![Redis](https://img.shields.io/badge/Redis-GEO%20%7C%20Queue%20%7C%20Pub%2FSub-dc382d)](https://redis.io/)

## Live Links

| Resource | URL |
|----------|-----|
| **Live Backend** | <https://tomato-live-neck.onrender.com> |
| **Interactive API Docs (Swagger UI)** | <https://tomato-live-neck.onrender.com/docs> |
| **Alternative API Docs (ReDoc)** | <https://tomato-live-neck.onrender.com/redoc> |
| **Health (Liveness)** | <https://tomato-live-neck.onrender.com/health> |
| **Health (DB + Redis Readiness)** | <https://tomato-live-neck.onrender.com/health/ready> |
| **GitHub Repository** | <https://github.com/Mohitkataria361/tomato-live> |

---

## System Design

### 1. High-Level Architecture

```mermaid
flowchart TB
    Client["Customers / Restaurants / Riders / Eval Harness"]
    RL["Sliding-Window Rate Limiter (Redis ZSET)"]
    API["FastAPI Application Server"]

    subgraph Modules["API Modules"]
        M1["M1 Auth & RBAC (JWT + bcrypt)"]
        M2["M2 Orders & State Machine"]
        M3["M3 Rider Location Ingestion"]
        M4["M4 Offer Accept / Reject"]
        M5["M5 Realtime SSE Gateway"]
        M6["M6 Payment Webhook (HMAC-SHA256)"]
        M7["M7 AI Support & Delay Classifier"]
    end

    subgraph Worker["Async Dispatch Worker (Background Loops)"]
        W1["dispatch_loop (FIFO queue consumer)"]
        W2["expiry_loop (30s timeout + DB sweep)"]
        W3["heartbeat_sweep_loop (60s offline pruner)"]
    end

    PG[("PostgreSQL (Neon)\nACID + Row Locks + Constraints")]
    RD[("Redis (Redis Cloud)\nGEO + TTL + Queue + ZSET + Pub/Sub")]
    LLM["Gemini API (Optional)\nTool-Calling / Deterministic Fallback"]

    Client --> RL --> API
    API --> M1 & M2 & M3 & M4 & M5 & M6 & M7

    M1 & M2 & M4 & M6 & M7 --> PG
    M2 -->|"LPUSH dispatch:queue (on READY)"| RD
    M3 -->|"GEOADD + EX 60 + PUBLISH ETA"| RD
    M4 -->|"SADD active_orders + ZREM expiry"| RD
    M5 <-->|"SUBSCRIBE order:{id}"| RD
    M7 --> LLM

    W1 -->|"RPOP dispatch:queue & GEOSEARCH"| RD
    W1 -->|"Create Offer (30s TTL)"| PG
    W2 -->|"ZRANGEBYSCORE offers:expiry"| RD
    W2 -->|"Mark EXPIRED & re-queue"| PG
    W3 -->|"ZREM stale > 60s"| RD
```

### 2. Order State Machine

```mermaid
stateDiagram-v2
    [*] --> PLACED: POST /api/orders (Idempotency-Key)
    PLACED --> ACCEPTED: Verified payment.succeeded webhook ONLY
    PLACED --> CANCELLED: Customer / Restaurant / Admin
    ACCEPTED --> READY: Restaurant / Admin (enqueues async dispatch)
    ACCEPTED --> CANCELLED: Customer / Restaurant / Admin
    READY --> PICKED_UP: Assigned Rider / Admin
    READY --> CANCELLED: Restaurant / Admin (releases rider & cancels offers)
    PICKED_UP --> DELIVERED: Assigned Rider / Admin (releases rider)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

### 3. Race-Safe Dispatch & Acceptance Flow

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as FastAPI API
    participant Redis as Redis
    participant Worker as Dispatch Worker
    participant PG as PostgreSQL
    participant RiderA as Rider A (nearest)
    participant RiderB as Rider B (next)

    Rest->>API: POST /api/orders/{id}/status (READY)
    API->>PG: Lock order FOR UPDATE, set READY, commit
    API->>Redis: LPUSH dispatch:queue {order_id}
    API-->>Rest: 200 OK (never dispatches in HTTP request)

    Worker->>Redis: RPOP dispatch:queue
    Worker->>Redis: GEOSEARCH riders:geo + check 60s TTL keys
    Worker->>PG: Insert Offer(PENDING, expires_at = now + 30s)
    Worker->>Redis: ZADD offers:expiry {expires_at} {offer_id}

    alt Rider A accepts AFTER 30s timeout
        RiderA->>API: POST /api/riders/A/offers/{offerId}/accept
        API->>PG: SELECT offer FOR UPDATE -> expired -> mark EXPIRED
        API->>Redis: LPUSH dispatch:queue {order_id}
        API-->>RiderA: 410 GONE (OFFER_EXPIRED)
        Worker->>Redis: Re-offer to Rider B
    else Rider A and Rider B race to accept
        RiderA->>API: Accept offer
        RiderB->>API: Accept offer
        API->>PG: Txn: FOR UPDATE offer -> UPDATE orders WHERE rider_id IS NULL -> UPDATE riders WHERE active_orders < capacity
        API-->>RiderA: 200 OK (winner)
        API-->>RiderB: 409 Conflict (ORDER_ALREADY_ASSIGNED)
    end
```

---

## Feature Coverage

| ID | Requirement | Status | Implementation |
|----|-------------|--------|----------------|
| **M1** | Auth & roles (`customer`, `restaurant`, `rider`, `admin`), validation, unified error format | Done | `app/core/security.py`, `app/core/deps.py`, `app/core/errors.py`, `app/routers/auth.py` |
| **M2** | Order state machine & idempotent creation (`Idempotency-Key`) | Done | `app/services/orders.py`, `app/routers/orders.py` |
| **M3** | High-frequency rider pings (`GEO`) & 60s offline detection | Done | `app/db/redis_store.py`, `app/services/dispatch.py`, `app/routers/riders.py` |
| **M4** | Async queue dispatch, 30s offer timeout, zero double assignment, capacity enforcement | Done | `app/workers/dispatch_worker.py`, `app/services/dispatch.py` |
| **M5** | Live tracking (SSE) with dynamic Haversine ETA | Done | `app/routers/orders.py`, `app/core/geo.py` |
| **M6** | HMAC-SHA256 signed payment webhook, replay window, idempotency | Done | `app/services/payments.py`, `app/routers/payments.py` |
| **M7** | AI support with tool calls & delay reason classification | Done | `app/services/support.py`, `app/routers/support.py` |
| **G1** | Concurrency & race integration tests | Done | `tests/test_dispatch_races.py` |
| **G2** | 200-order / 100-moving-rider simulator script | Done | `scripts/simulator.py` |
| **Bonus** | Redis sliding-window rate limiting | Done (Live) | `app/middleware/rate_limit.py` |
| **Bonus** | Surge-aware dispatch radius & load-balanced scoring | Done (Live) | `app/services/dispatch.py` |

> **Honest note on batching:** Riders with `capacity = 2` can safely hold 2 concurrent orders (enforced transactionally and by DB `CHECK` constraints). Full **route-corridor batching** (measuring pickup/dropoff detour overlap before stacking) is listed under *Next Steps*.

---

## Complete API Reference

Interactive schemas and Try-it-out UI are available at **`/docs`**.

### Health & Docs

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `GET`, `HEAD` | `/health` | Public | Liveness probe (supports `HEAD` for UptimeRobot/monitors) |
| `GET`, `HEAD` | `/health/ready` | Public | Verifies PostgreSQL + Redis connectivity (`200` / `503`) |
| `GET` | `/docs` | Public | OpenAPI Swagger UI |
| `GET` | `/redoc` | Public | ReDoc API documentation |
| `GET` | `/openapi.json` | Public | Raw OpenAPI 3.1 schema |

### Auth & RBAC (M1)

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/auth/register` | Public | Register `customer`, `restaurant` (requires `lat`/`lng`), or `rider` (`capacity`). Self-registering `admin` is blocked (`403`). |
| `POST` | `/api/auth/login` | Public | Authenticate with email/password; returns Bearer JWT (`sub`, `role`, `iat`, `exp`). |
| `GET` | `/api/auth/me` | Any JWT | Return authenticated actor profile. |
| `GET` | `/api/auth/admin-check` | `admin` | Verify admin RBAC access. |

### Orders & Live Tracking (M2, M5)

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/orders` | `customer`, `admin` | Create order (`Idempotency-Key` header supported). Returns `201` on create, `200` on replay. Always includes `id`, `status`, and numeric `total`. |
| `GET` | `/api/orders` | Any JWT | List orders scoped to caller's role (all for `admin`). |
| `GET` | `/api/orders/{order_id}` | Owner / Assigned Rider / `admin` | Fetch full order JSON including `id`, `status`, `total`, `eta_seconds`, `distance_meters`, `rider_location`, and chronological `events`. |
| `POST` | `/api/orders/{order_id}/status` | Role-scoped | Transition state machine under row lock (`FOR UPDATE`). `PLACED → ACCEPTED` is restricted to verified payment webhook. `READY` enqueues async dispatch. `DELIVERED` / `CANCELLED` releases rider capacity. |
| `GET` | `/api/orders/{order_id}/track` | Owner / Assigned Rider / `admin` | **SSE stream** (`text/event-stream`). Accepts `Authorization: Bearer <jwt>` or `?token=<jwt>` (for browser `EventSource`). Emits `snapshot`, `status`, `rider_assigned`, `location`, and `: keepalive` every 15s. |

### Riders & Dispatch (M3, M4)

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/riders/{rider_id}/location` | Matching `rider`, `admin` | Ingest GPS ping (`{"lat", "lng"}`) into Redis `GEO` with 60s offline TTL and broadcast updated Haversine ETA to active orders over Pub/Sub. |
| `GET` | `/api/riders/{rider_id}/offers` | Matching `rider`, `admin` | Lazily expires overdue offers and returns `{"offers": [{"offer_id", "order_id", "expires_at"}]}`. |
| `POST` | `/api/riders/{rider_id}/offers/{offer_id}/accept` | Matching `rider`, `admin` | Atomic transaction (`FOR UPDATE` + conditional order claim + conditional rider capacity increment). Returns `409` on race/capacity, `410` after 30s timeout (and re-queues order). |
| `POST` | `/api/riders/{rider_id}/offers/{offer_id}/reject` | Matching `rider`, `admin` | Marks offer `REJECTED` and immediately re-queues order for the next nearest rider. |

### Payments (M6)

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Reads raw request bytes before JSON parsing. Verifies `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` with `hmac.compare_digest` and 300s replay window. Idempotently records `event.id` in `processed_webhooks`. Transitions `PLACED → ACCEPTED` only on `payment.succeeded`. |

### AI Support & Delay Classification (M7)

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/support/ask` | Order owner / `admin` | Answers *"where is my order?"* / *"why is it late?"* strictly from real tool calls (`get_order_status`, `get_rider_eta`, `get_order_timeline`, `classify_delay`). Uses Gemini function-calling when `GEMINI_API_KEY` is configured and fails over cleanly to a deterministic tool-grounded response otherwise. |
| `GET` | `/api/support/orders/{order_id}/delay` | Order owner / `admin` | Returns live delay classification (`ON_TIME`, `PAYMENT_PENDING`, `RESTAURANT_PREP_DELAY`, `NO_RIDER_AVAILABLE`, `RIDER_TRAFFIC_DELAY`, `CANCELLED`, `DELIVERED`) plus telemetry signals. |

### Evaluation Hook

| Method | Endpoint | Auth | Description |
|--------|----------|------|-------------|
| `POST` | `/api/eval/actors` | Public (env-gated) | Enabled when `ENABLE_EVAL_HOOKS=true` (returns `404` when disabled). Accepts `{"riders", "restaurants", "customers", "near": {"lat", "lng"}, "rider_capacity"}` and returns `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`. |

---

## Unified Error Format

Every error (validation, auth, domain conflicts, rate limits, unhandled 500s) uses one consistent schema:

```json
{
  "error": {
    "code": "INVALID_TRANSITION",
    "message": "Cannot transition order from DELIVERED to READY",
    "details": null
  }
}
```

Key codes: `UNAUTHORIZED` (`401`), `TOKEN_EXPIRED` (`401`), `INVALID_WEBHOOK_SIGNATURE` (`401`), `WEBHOOK_TIMESTAMP_OUT_OF_RANGE` (`401`), `FORBIDDEN` (`403`), `NOT_FOUND` (`404`), `INVALID_TRANSITION` (`409`), `PAYMENT_REQUIRED` (`409`), `ORDER_ALREADY_ASSIGNED` (`409`), `RIDER_AT_CAPACITY` (`409`), `OFFER_EXPIRED` (`410`), `VALIDATION_ERROR` (`422`), `RATE_LIMITED` (`429`).

---

## Data Layer & Defense in Depth

### PostgreSQL Schema (`alembic/versions/0001_initial_schema.py`)

Each actor profile (`customers`, `restaurants`, `riders`) shares the same UUID PK as `users.id`, so the JWT `sub` claim maps unambiguously to the actor ID.

| Table | Purpose & Key Safeguards |
|-------|--------------------------|
| `users` | Auth credentials (`bcrypt` hash), `role` enum (`customer`, `restaurant`, `rider`, `admin`) |
| `customers` | Default dropoff coordinates |
| `restaurants` | Name, pickup coordinates (`lat`, `lng`), `is_open` |
| `riders` | `capacity`, `active_orders` with `CHECK (capacity > 0)`, `CHECK (active_orders >= 0)`, `CHECK (active_orders <= capacity)` |
| `orders` | `id`, `status`, `payment_status`, `items` (`JSONB`), `total` (`NUMERIC(10,2)`), coordinates, `delay_reason`, lifecycle timestamps, partial unique index `uq_orders_customer_idempotency_key` on `(customer_id, idempotency_key)` |
| `order_events` | Immutable audit/timeline log powering SSE & M7 AI support |
| `offers` | Dispatch offers with `expires_at` and partial unique index `uq_offers_one_accepted_per_order` on `(order_id) WHERE status = 'ACCEPTED'` |
| `processed_webhooks` | `event_id` PK guaranteeing idempotent webhook execution |

### Redis Data Structures

| Key | Type | Purpose |
|-----|------|---------|
| `riders:geo` | `GEO` | Live rider coordinates (`GEOADD` / `GEOSEARCH`) |
| `rider:last_seen:{id}` | `String` (`EX 60`) | 60s online heartbeat TTL for offline detection |
| `rider:loc:{id}` | `Hash` (`EX 120`) | Latest lat/lng + timestamp snapshot for ETA calculations |
| `riders:heartbeat` | `ZSET` | Score = last ping unix time; swept every 15s to prune stale riders |
| `rider:active_orders:{id}` | `Set` | Fast lookup of active orders assigned to a rider on location pings |
| `dispatch:queue` | `List` | Async FIFO dispatch queue (`LPUSH` / `RPOP`) |
| `offers:expiry` | `ZSET` | Score = `expires_at` unix time for 30s timeout processing |
| `order:{id}` | `Pub/Sub` | Realtime fan-out to SSE tracking subscribers |
| `rl:{scope}:{actor}` | `ZSET` | Sliding-window rate-limiter buckets (per JWT `sub` or IP) |

### Rate Limits (Bonus)

| Scope | Path Pattern | Default Limit | Bucket Key |
|-------|--------------|---------------|------------|
| `auth` | `/api/auth/*` | `60 / min` | Client IP (or JWT `sub`) |
| `support` | `/api/support/*` | `30 / min` | JWT `sub` |
| `location` | `/api/riders/*/location` | `1200 / min` | JWT `sub` |
| `default` | All other API routes | `300 / min` | JWT `sub` |

Exempt paths: `/health`, `/health/ready`, `/docs`, `/redoc`, `/openapi.json`, `/api/eval/*`, `/api/payments/webhook`, and `GET /api/orders/*/track` (SSE). Returns `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` on `429`. Fails open if Redis is temporarily unreachable.

---

## Verification & Benchmarks

### Automated Test Suite (`pytest -v`)

**18 / 18 tests passing** covering:
- M1 health/HEAD probes, `/docs`, registration/login/RBAC, unified error envelope, `eval/actors` on/off flag
- M2 order creation, numeric `total`, `Idempotency-Key` replay, illegal transitions, cancellations
- M3 offline rider excluded (>60s TTL), nearest rider selection, live ETA recalculation
- M4 accept lifecycle, **late accept after 30s timeout → `410 GONE` & re-queued to next rider**
- M5 SSE snapshot & `?token=` query auth
- M6 missing/forged/expired-timestamp webhooks rejected (`401`), valid processed, duplicate `event.id` deduped
- M7 authorization, tool-grounded answers, `PAYMENT_PENDING`, `RESTAURANT_PREP_DELAY`, `NO_RIDER_AVAILABLE`
- G1 concurrent accept race (5 riders → 1 winner), capacity race (`capacity=1`, 3 offers → 1 winner), concurrent `Idempotency-Key` creation (5 parallel requests → 1 DB row)
- Bonus Redis sliding-window rate-limiter headers and `429 RATE_LIMITED`

### Live Simulator Results (`scripts/simulator.py`)

| Environment | Load | Assigned | Double Assign | Capacity Violations | SSE Events | Accept Latency (p50 / p95) | Errors |
|-------------|------|----------|---------------|---------------------|------------|----------------------------|--------|
| Local Docker (PG 16 + Redis 7) | 20 orders / 10 riders | `20 / 20` | `0` | `0` | `3` | `189.3 ms / 365.5 ms` | `none` |
| Render Live (Neon + Redis Cloud) | 20 orders / 10 riders | `20 / 20` | `0` | `0` | `3` | `565.6 ms / 1513.0 ms` | `none` |

### Live Test Hook Check (`https://tomato-live-neck.onrender.com`)

Verified live:
- `POST /api/eval/actors` → exact contract (`riders[{id, token, capacity}]`, `restaurants[{id, token}]`, `customers[{id, token}]`)
- `GET /api/riders/{id}/offers` → `{"offers": [{"offer_id", "order_id", ...}]}`
- `POST /api/payments/webhook` → signed with `whsec_aiopen_r2_test`; forged & replayed old timestamps rejected (`401`), duplicate `event.id` returns `duplicate`
- Order JSON → includes `id`, `status`, and numeric `total`

---

## Project Structure

```text
tomato/
├── app/
│   ├── main.py                  # FastAPI factory, middleware, lifespan, worker startup
│   ├── core/
│   │   ├── config.py            # Env settings + Neon asyncpg URL normalization
│   │   ├── deps.py              # JWT auth & RBAC dependencies
│   │   ├── errors.py            # AppError hierarchy & unified exception handlers
│   │   ├── geo.py               # Haversine distance & ETA calculation
│   │   └── security.py          # bcrypt hashing & PyJWT encode/decode
│   ├── db/
│   │   ├── base.py              # SQLAlchemy DeclarativeBase + naming conventions
│   │   ├── models.py            # Complete M1-M7 ORM schema & constraints
│   │   ├── redis.py             # Async Redis client singleton
│   │   ├── redis_store.py       # RedisRealtimeStore + InMemoryRealtimeStore (tests)
│   │   └── session.py           # Async engine, sessionmaker, health check
│   ├── middleware/
│   │   └── rate_limit.py        # Redis sliding-window rate limiter (Bonus)
│   ├── routers/                 # health, auth, orders (+SSE), riders, payments, support, eval
│   ├── schemas/                 # Pydantic v2 request/response contracts
│   ├── services/                # actors, orders, payments, dispatch, support
│   └── workers/
│       └── dispatch_worker.py   # Async queue consumer, 30s expiry & 60s offline sweeper
├── alembic/                     # Async Alembic migrations (0001_initial_schema)
├── scripts/
│   └── simulator.py             # G2 load simulator & invariant verifier
├── tests/                       # M1-M7 + G1 concurrency race tests
├── docker-compose.yml           # Local PostgreSQL 16 + Redis 7
├── Dockerfile                   # Runs migrations + Uvicorn on $PORT
├── render.yaml                  # Render Blueprint config
└── .env.example                 # Environment variable template
```

---

## Local Setup & Commands

```powershell
# 1. Virtual environment & dependencies
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

# 2. Environment config
Copy-Item .env.example .env

# 3. Start PostgreSQL 16 & Redis 7
docker compose up -d

# 4. Run migrations & API server (includes async dispatch worker)
alembic upgrade head
uvicorn app.main:app --reload
```

Standalone worker (optional, if running web with `RUN_DISPATCH_WORKER=false`):
```powershell
python -m app.workers.dispatch_worker
```

Run tests (SQLite WAL by default; use a dedicated DB for PostgreSQL race tests):
```powershell
# Fast full suite
pytest -v

# G1 race tests against real PostgreSQL
docker exec tomato-postgres psql -U tomato -d tomato -c "CREATE DATABASE tomato_test;"
$env:TEST_DATABASE_URL = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_test"
pytest tests/test_dispatch_races.py -v
```

Run G2 load simulator against local or live deployment:
```powershell
python scripts/simulator.py --base-url https://tomato-live-neck.onrender.com --orders 200 --riders 100 --concurrency 15 --settle-seconds 60
```

---

## Environment Variables

| Variable | Description | Example / Default |
|----------|-------------|-------------------|
| `DATABASE_URL` | PostgreSQL URL (`postgres://`, `postgresql://`, Neon `sslmode`/`channel_binding` auto-normalized) | `postgresql+asyncpg://...` |
| `REDIS_URL` | Redis URL (Redis Cloud recommended — no monthly command cap) | `redis://default:...@host:port` |
| `JWT_SECRET` | Secret key for signing JWTs | Strong 32+ char random string |
| `ENABLE_EVAL_HOOKS` | Enables `POST /api/eval/actors` | `true` |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook verification secret | `whsec_aiopen_r2_test` |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | Replay-window tolerance | `300` |
| `RUN_DISPATCH_WORKER` | Run async worker in-process inside FastAPI lifespan | `true` |
| `RIDER_OFFLINE_TTL_SECONDS` | Seconds without ping before rider goes offline | `60` |
| `OFFER_TIMEOUT_SECONDS` | Offer acceptance deadline before re-queueing | `30` |
| `RATE_LIMIT_ENABLED` | Enable Redis sliding-window rate limiter | `true` |
| `GEMINI_API_KEY` | Optional Gemini API key for M7 LLM tool-calling | *(optional)* |
| `GEMINI_MODEL` | Gemini model ID | `gemini-2.0-flash` |
| `ENVIRONMENT` | Environment label shown on `/health` | `production` |

---

## Key Design Decisions & Next Steps

1. **Preventing double assignment & capacity overflow:** `accept_offer` runs a single PostgreSQL transaction combining `SELECT ... FOR UPDATE` on `offers`, conditional `UPDATE orders SET rider_id = :rider_id WHERE id = :order_id AND rider_id IS NULL AND status = 'READY'`, and conditional `UPDATE riders SET active_orders = active_orders + 1 WHERE active_orders < capacity` (rolling back if full). Database constraints provide defense in depth: `CHECK (active_orders <= capacity)` and partial unique index `uq_offers_one_accepted_per_order`.
2. **Handling accepts after the 30s timeout:** Inside the row lock, `accept_offer` checks `status == 'PENDING'` and `now <= expires_at`. Expired accepts transition the offer to `EXPIRED`, re-queue the order to `dispatch:queue` for the next nearest rider, and return `410 GONE` (`OFFER_EXPIRED`). The background expiry loop sweeps both Redis `offers:expiry` and PostgreSQL every second as a safety net.
3. **Scaling location writes:** High-frequency 5s GPS pings write exclusively to Redis in memory (`GEOADD`, `SET ... EX 60`, `HSET`, `ZADD`) instead of hitting PostgreSQL, avoiding DB write amplification. `GEOSEARCH` filters out expired riders via TTL keys, a periodic sweep prunes stale entries, and ETA updates publish over Redis Pub/Sub only for orders actively assigned to that rider.
4. **FIFO dispatch fairness:** Waiting `READY` orders are dispatched in FIFO order so older orders don't starve, while surge-aware radius expansion (`5 km → 10–25 km` when queue > 20) and `NO_RIDER_AVAILABLE` classification handle supply crunches.
5. **What I'd build next:**
   - Corridor/detour-aware route batching (stack 2 orders only when detour stays within SLA)
   - Dead-letter / ops escalation queue for long-unassigned `READY` orders
   - OpenTelemetry tracing & Prometheus metrics for dispatch latency and queue depth
   - Horizontal scaling note: replace in-process `DispatchWorker` with dedicated worker replicas (`RUN_DISPATCH_WORKER=false` on web) backed by Redis Streams consumer groups
