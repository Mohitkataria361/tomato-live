# Tomato Live — Order Dispatch & Live Tracking Backend

Backend service for hyperlocal food delivery dispatch, live rider tracking with ETA, signed payment webhooks, and grounded AI support.

## Stack

- **API:** Python (FastAPI + Uvicorn) with OpenAPI docs at `/docs`
- **Database:** PostgreSQL (SQLAlchemy 2.0 async + `asyncpg` + Alembic)
- **Cache / Geo / Queue / PubSub:** Redis (`redis-py` async)
- **Auth:** JWT (`PyJWT`) + `bcrypt` password hashing
- **AI Support (planned Day 4):** Gemini API with strict tool-calling and deterministic fallback

## Project Structure

```text
app/
├── main.py              # FastAPI app factory, CORS, lifespan, /docs
├── core/                # Settings, unified error envelope, JWT/bcrypt, RBAC deps
├── db/                  # Async engine, Redis client, complete M1-M7 ORM models
├── schemas/             # Pydantic request/response contracts
├── routers/             # Health, Auth, Evaluation hooks (orders/riders/payments/support next)
└── services/            # Business logic (eval actor seeding, upcoming dispatch/tracking/AI)
alembic/                 # Async Alembic migrations (0001_initial_schema)
tests/                   # Automated pytest suite
```

## Quick Start (Local)

1. **Create a virtualenv and install dependencies:**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements-dev.txt
   ```

2. **Configure environment variables:**
   ```powershell
   Copy-Item .env.example .env
   ```

3. **Start PostgreSQL and Redis:**
   ```powershell
   docker compose up -d
   ```

4. **Run database migrations:**
   ```powershell
   alembic upgrade head
   ```

5. **Run the API server:**
   ```powershell
   uvicorn app.main:app --reload
   ```
   Open <http://localhost:8000/docs> for interactive OpenAPI documentation.

6. **Run tests:**
   ```powershell
   pytest -v
   ```

## Implemented Today (Day 1 Foundation)

- FastAPI app factory with CORS, lifespan cleanup, `/health`, `/health/ready`, and `/docs`
- Complete PostgreSQL schema (`users`, `customers`, `restaurants`, `riders`, `orders`, `order_events`, `offers`, `processed_webhooks`) with Alembic migration `0001_initial_schema`
- Defense-in-depth DB constraints:
  - `riders`: `active_orders >= 0 AND active_orders <= capacity`
  - `orders`: partial unique index on `(customer_id, idempotency_key)`
  - `offers`: partial unique index on `(order_id) WHERE status = 'ACCEPTED'`
- **M1 Auth & RBAC:** `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, unified error envelope `{"error": {"code", "message", "details"}}`
- **Eval Hook:** `POST /api/eval/actors` (gated by `ENABLE_EVAL_HOOKS=true`)

## Roadmap

- **Day 2:** M2 Order state machine + `Idempotency-Key`, M6 Signed payment webhook (`whsec_aiopen_r2_test`)
- **Day 3:** M3 Redis GEO rider pings + 60s offline TTL, M4 Async dispatch worker + atomic accept + 30s timeout
- **Day 4:** M5 SSE live tracking + Haversine ETA, M7 AI support tool-calling + delay classifier
- **Day 5:** G1 Concurrency race tests, G2 200 orders / 100 riders simulator
- **Day 6:** Bonus (Redis sliding-window rate limiting), deployment verification & walkthrough prep
