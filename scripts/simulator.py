"""G2 Simulator: spin up moving riders and concurrent orders against any Tomato Live server.

Example (full load):
    python scripts/simulator.py --base-url http://localhost:8000 --orders 200 --riders 100

Example (quick smoke test):
    python scripts/simulator.py --base-url http://localhost:8000 --orders 20 --riders 10 --duration 15
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
from collections import Counter
from typing import Any

import httpx


def sign_webhook(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256
    ).hexdigest()
    return f"t={ts},v1={digest}"


def jitter(lat: float, lng: float, spread: float = 0.015) -> tuple[float, float]:
    return lat + random.uniform(-spread, spread), lng + random.uniform(-spread, spread)


async def run_simulation(args: argparse.Namespace) -> None:
    t_start = time.monotonic()
    center_lat, center_lng = 12.9716, 77.5946
    stats_errors: Counter[str] = Counter()
    accept_latencies_ms: list[float] = []
    order_assignments: dict[str, set[str]] = {}
    rider_active_peaks: Counter[str] = Counter()
    rider_active_now: Counter[str] = Counter()
    rider_capacities: dict[str, int] = {}
    sse_events_received = 0
    stop_event = asyncio.Event()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=args.base_url, timeout=30.0, limits=limits) as client:
        print(
            f"[sim] Seeding {args.riders} riders, {args.restaurants} restaurants, "
            f"{args.customers} customers on {args.base_url}..."
        )
        eval_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": args.rider_capacity,
            },
        )
        eval_resp.raise_for_status()
        actors = eval_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        for r in riders:
            rider_capacities[r["id"]] = r["capacity"]

        # Rider state: coordinates and movement loop
        rider_coords = {r["id"]: list(jitter(center_lat, center_lng)) for r in riders}
        rider_lock = asyncio.Lock()

        async def rider_loop(rider: dict[str, Any]) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            while not stop_event.is_set():
                # 1. Move slightly and send location ping
                lat, lng = rider_coords[rid]
                lat += random.uniform(-0.0005, 0.0005)
                lng += random.uniform(-0.0005, 0.0005)
                rider_coords[rid] = [lat, lng]

                try:
                    ping = await client.post(
                        f"/api/riders/{rid}/location",
                        headers=headers,
                        json={"lat": lat, "lng": lng},
                    )
                    if ping.status_code != 200:
                        stats_errors[f"ping_{ping.status_code}"] += 1
                except Exception as exc:
                    stats_errors[f"ping_exc:{type(exc).__name__}"] += 1

                # 2. Poll and accept available offers
                try:
                    offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if offers_resp.status_code == 200:
                        for offer in offers_resp.json().get("offers", []):
                            t0 = time.monotonic()
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                accept_latencies_ms.append((time.monotonic() - t0) * 1000.0)
                                oid = offer["order_id"]
                                async with rider_lock:
                                    order_assignments.setdefault(oid, set()).add(rid)
                                    rider_active_now[rid] += 1
                                    rider_active_peaks[rid] = max(
                                        rider_active_peaks[rid], rider_active_now[rid]
                                    )
                                # Quickly complete delivery so capacity cycles cleanly
                                await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "PICKED_UP"},
                                )
                                await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "DELIVERED"},
                                )
                                async with rider_lock:
                                    rider_active_now[rid] = max(0, rider_active_now[rid] - 1)
                            elif acc.status_code not in (409, 410):
                                stats_errors[f"accept_{acc.status_code}"] += 1
                    else:
                        stats_errors[f"offers_{offers_resp.status_code}"] += 1
                except Exception as exc:
                    stats_errors[f"offer_exc:{type(exc).__name__}"] += 1

                await asyncio.sleep(args.ping_interval)

        # Warm up initial rider pings before orders go READY
        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        await asyncio.sleep(min(2.0, args.ping_interval))

        sem = asyncio.Semaphore(args.concurrency)
        created_orders: list[tuple[str, str]] = []
        orders_lock = asyncio.Lock()

        async def order_flow(idx: int) -> None:
            nonlocal sse_events_received
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                cust_headers = {
                    "Authorization": f"Bearer {cust['token']}",
                    "Idempotency-Key": f"sim-order-{int(t_start * 1000)}-{idx}",
                }
                rest_headers = {"Authorization": f"Bearer {rest['token']}"}
                total = round(random.uniform(8.0, 45.0), 2)

                try:
                    c_resp = await client.post(
                        "/api/orders",
                        headers=cust_headers,
                        json={
                            "restaurant_id": rest["id"],
                            "items": [{"name": "Combo Meal", "price": total, "qty": 1}],
                            "total": total,
                        },
                    )
                    if c_resp.status_code not in (200, 201):
                        stats_errors[f"create_{c_resp.status_code}"] += 1
                        return
                    order_id = c_resp.json()["id"]
                    async with orders_lock:
                        created_orders.append((order_id, cust["token"]))

                    # Pay via signed webhook
                    raw = json.dumps(
                        {
                            "id": f"evt_sim_{int(time.time() * 1000)}_{idx}",
                            "type": "payment.succeeded",
                            "data": {"order_id": order_id, "amount": total},
                        }
                    ).encode("utf-8")
                    w_resp = await client.post(
                        "/api/payments/webhook",
                        content=raw,
                        headers={
                            "Content-Type": "application/json",
                            "X-Signature": sign_webhook(raw, args.webhook_secret),
                        },
                    )
                    if w_resp.status_code != 200:
                        stats_errors[f"webhook_{w_resp.status_code}"] += 1
                        return

                    # Transition to READY (triggers async dispatch queue)
                    r_resp = await client.post(
                        f"/api/orders/{order_id}/status",
                        headers=rest_headers,
                        json={"status": "READY"},
                    )
                    if r_resp.status_code != 200:
                        stats_errors[f"ready_{r_resp.status_code}"] += 1
                        return

                    # Spot-check SSE live tracking on the first order
                    if idx == 0:
                        try:
                            async with client.stream(
                                "GET",
                                f"/api/orders/{order_id}/track?token={cust['token']}&max_events=3",
                            ) as stream:
                                async for line in stream.aiter_lines():
                                    if line.startswith("event:"):
                                        sse_events_received += 1
                        except Exception as exc:
                            stats_errors[f"sse_exc:{type(exc).__name__}"] += 1
                except Exception as exc:
                    stats_errors[f"order_exc:{type(exc).__name__}"] += 1

        print(f"[sim] Dispatching {args.orders} orders (concurrency={args.concurrency})...")
        await asyncio.gather(*[order_flow(i) for i in range(args.orders)])

        # Allow riders time to finish accepting and delivering in-flight orders
        wait_deadline = time.monotonic() + args.settle_seconds
        while time.monotonic() < wait_deadline:
            if len(order_assignments) >= len(created_orders):
                break
            await asyncio.sleep(0.5)

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

    # Final invariant checks
    double_assigned = {oid: rids for oid, rids in order_assignments.items() if len(rids) > 1}
    capacity_violations = {
        rid: peak
        for rid, peak in rider_active_peaks.items()
        if peak > rider_capacities.get(rid, args.rider_capacity)
    }

    elapsed = time.monotonic() - t_start
    print("\n================ SIMULATION REPORT ================")
    print(f"Elapsed time:          {elapsed:.2f}s")
    print(f"Orders created:        {len(created_orders)} / {args.orders}")
    print(f"Orders assigned:       {len(order_assignments)}")
    print(f"Double assignments:    {len(double_assigned)}  (MUST BE 0)")
    print(f"Capacity violations:   {len(capacity_violations)}  (MUST BE 0)")
    print(f"SSE events (order #0): {sse_events_received}")
    if accept_latencies_ms:
        p50 = statistics.median(accept_latencies_ms)
        p95 = sorted(accept_latencies_ms)[int(0.95 * (len(accept_latencies_ms) - 1))]
        print(f"Accept latency p50/p95:{p50:.1f}ms / {p95:.1f}ms")
    if stats_errors:
        print(f"Errors:                {dict(stats_errors)}")
    else:
        print("Errors:                none")
    print("===================================================\n")

    if double_assigned or capacity_violations:
        raise SystemExit(1)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tomato Live load & dispatch simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--ping-interval", type=float, default=2.0)
    parser.add_argument("--settle-seconds", type=float, default=30.0)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(run_simulation(parse_args()))
