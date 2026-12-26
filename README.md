# Tomato Live — Order Dispatch & Live Tracking Backend

Backend service for hyperlocal food delivery dispatch, live rider tracking with ETA, signed payment webhooks, grounded AI support, and sliding-window rate limiting.

## Architecture

```text
Client / Evaluator
       │
       ▼
FastAPI API + Sliding-Window Rate Limiter (Bonus)
  ├── M1 Auth / JWT / RBAC / Unified Errors
  ├── M2 Orders + State Machine + Idempotency-Key
  ├── M3 Rider Location Pings (Redis GEO + 60s TTL)
  ├── M4 Offer Accept/Reject (Atomic PG txn + FOR UPDATE)
  ├── M5 Live Tracking SSE (Redis Pub/Sub + Haversine ETA)
  ├── M6 Payment Webhook (HMAC-SHA256 + Replay Window + Idempotency)
  └── M7 AI Support (Gemini tool-calling + deterministic grounded fallback)
       │                         │
       ▼                         ▼
PostgreSQL (asyncpg)           Redis (GEO, Queue, ZSET, Pub/Sub, Rate Limit)
  └── Orders, Offers,            ▲
      Riders, Events,            │
      ProcessedWebhooks    Async Dispatch Worker (in-process or standalone)
                            ├── dispatch_loop (LPUSH/RPOP queue)
                            ├── expiry_loop (30s timeout re-queue + DB sweep)
                            └── heartbeat_sweep_loop (60s offline pruning)
```

## API Contract & Interactive Docs

Open **`/docs`** (Swagger UI) or **`/redoc`** for the full OpenAPI specification.

| Area | Endpoint | Notes |
|------|----------|-------|
| Health | `GET /health`, `GET /health/ready` | Liveness & DB/Redis readiness |
| Auth (M1) | `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me` | JWT (`sub`, `role`), `bcrypt` |
| Orders (M2) | `POST /api/orders` | Supports `Idempotency-Key` header; returns `id`, `status`, `total` |
| Orders (M2) | `GET /api/orders`, `GET /api/orders/:id` | Includes ETA, rider location, event timeline |
| State Machine (M2) | `POST /api/orders/:id/status` | Enforces legal transitions & roles; enqueues dispatch on `READY` |
| Rider Pings (M3) | `POST /api/riders/:id/location` | Redis `GEOADD` + 60s TTL heartbeat + Pub/Sub ETA broadcast |
| Offers (M4) | `GET /api/riders/:id/offers` | Returns `{"offers": [{"offer_id", "order_id", ...}]}` |
| Dispatch (M4) | `POST /api/riders/:id/offers/:offerId/accept` | Atomic txn, `409` on race/capacity, `410` after 30s timeout |
| Dispatch (M4) | `POST /api/riders/:id/offers/:offerId/reject` | Rejects & immediately re-queues for next nearest rider |
| Live Tracking (M5) | `GET /api/orders/:id/track` | SSE (`snapshot`, `status`, `rider_assigned`, `location`, `: keepalive`). Supports `Authorization: Bearer` or `?token=` |
| Payments (M6) | `POST /api/payments/webhook` | Raw-body HMAC-SHA256 `X-Signature: t=<unix>,v1=<hex>`, 300s replay window, idempotent `event.id` |
| AI Support (M7) | `POST /api/support/ask`, `GET /api/support/orders/:id/delay` | Tool-grounded answers + delay classification |
| Eval Hook | `POST /api/eval/actors` | Enabled when `ENABLE_EVAL_HOOKS=true` |

### Unified Error Format

All errors (validation, auth, domain conflicts, rate limits, 500s) return:

```json
{
  "error": {
    "code": "INVALID_TRANSITION",
    "message": "Cannot transition order from DELIVERED to READY",
    "details": null
  }
}
```

### Order State Machine

- `PLACED` → `ACCEPTED` (**only via verified payment webhook**), `CANCELLED`
- `ACCEPTED` → `READY`, `CANCELLED`
- `READY` → `PICKED_UP`, `CANCELLED` (releases rider capacity & cancels pending offers)
- `PICKED_UP` → `DELIVERED` (releases rider capacity)
- `DELIVERED`, `CANCELLED` → terminal

## Bonus Features Implemented

1. **Redis Sliding-Window Rate Limiting** (`app/middleware/rate_limit.py`):
   - Per-user JWT `sub` buckets (IP fallback for unauthenticated routes) so 100+ riders from one evaluator IP do not throttle each other.
   - Emits `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` headers; returns `429 RATE_LIMITED`.
   - Fails open if Redis is temporarily unreachable.
2. **Surge-Aware Dispatch Scoring** (`app/services/dispatch.py`):
   - Widens search radius immediately when queue depth exceeds 20 orders.
   - Scores eligible riders by `distance_km + (0.25 * active_orders)` to favor idle riders while still utilizing spare rider capacity during peaks.

## Quick Start (Local)

```powershell
# 1. Create virtualenv & install deps
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

# 2. Configure env
Copy-Item .env.example .env

# 3. Start PostgreSQL 16 and Redis 7
docker compose up -d

# 4. Run migrations & API server (includes async dispatch worker)
alembic upgrade head
uvicorn app.main:app --reload
```

Optional standalone worker process (if deploying separately with `RUN_DISPATCH_WORKER=false` on web):

```powershell
python -m app.workers.dispatch_worker
```

## Testing & Simulator

### Run Automated Tests (M1–M7, G1 Races, Bonus Rate Limit)

```powershell
pytest -v
```

To run the G1 concurrency race tests against a real PostgreSQL database (use a dedicated test DB because the fixture drops tables on teardown):

```powershell
docker exec tomato-postgres psql -U tomato -d tomato -c "CREATE DATABASE tomato_test;"
$env:TEST_DATABASE_URL = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_test"
pytest tests/test_dispatch_races.py -v
```

### Run G2 Load Simulator (200 Orders, 100 Moving Riders)

```powershell
python scripts/simulator.py --base-url http://localhost:8000 --orders 200 --riders 100
```

Against your deployed URL:

```powershell
python scripts/simulator.py --base-url https://your-app.onrender.com --orders 200 --riders 100
```

## Deployment (Render + Neon/Supabase + Upstash)

A ready-to-use `Dockerfile` and `render.yaml` are included. Set these environment variables:

- `DATABASE_URL` — PostgreSQL connection string (`postgres://` / `postgresql://` are auto-normalized to `postgresql+asyncpg://`)
- `REDIS_URL` — Redis / Upstash URL (`rediss://...`)
- `JWT_SECRET` — Strong random string
- `ENABLE_EVAL_HOOKS=true`
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- `RUN_DISPATCH_WORKER=true`
- `RATE_LIMIT_ENABLED=true`
- `GEMINI_API_KEY` — Optional (falls back to deterministic tool-grounded answers if unset)

## Design Notes (Walkthrough Prep)

1. **Preventing double assignment & capacity overflow:** `POST /api/riders/:id/offers/:offerId/accept` runs a single PostgreSQL transaction using `SELECT ... FOR UPDATE` on `offers`, conditional `UPDATE orders SET rider_id = :rider_id WHERE id = :order_id AND rider_id IS NULL AND status = 'READY'`, and conditional `UPDATE riders SET active_orders = active_orders + 1 WHERE active_orders < capacity` (rolling back atomically if full). Database constraints provide defense in depth: `CHECK (active_orders <= capacity)` and partial unique index `uq_offers_one_accepted_per_order`.
2. **Accepting after the 30s timeout:** Inside the row lock, the accept endpoint verifies `now <= expires_at` and `status == 'PENDING'`. Late accepts mark the offer `EXPIRED`, re-queue the order to `dispatch:queue` for the next nearest rider, and return `410 GONE` (`OFFER_EXPIRED`). The background expiry loop also polls Redis ZSET `offers:expiry` plus runs a DB safety sweep every second.
3. **Scaling location writes:** High-frequency 5s pings write solely to Redis in memory (`GEOADD riders:geo`, `SET rider:last_seen:<id> EX 60`, `HSET rider:loc:<id>`, `ZADD riders:heartbeat`) instead of hammering PostgreSQL. `GEOSEARCH` filters by live TTL keys and a periodic sweep prunes stale riders from the GEO index.
