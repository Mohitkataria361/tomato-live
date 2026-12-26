import json
import time

import pytest
from httpx import AsyncClient

from app.db.redis_store import InMemoryRealtimeStore
from tests.conftest import sign_webhook_body


async def _seed_actors(client: AsyncClient, riders: int = 1, restaurants: int = 1, customers: int = 1):
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    return resp.json()


@pytest.mark.asyncio
async def test_order_idempotency_and_contract(client: AsyncClient) -> None:
    actors = await _seed_actors(client)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    headers = {
        "Authorization": f"Bearer {customer['token']}",
        "Idempotency-Key": "idem-order-001",
    }
    payload = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Margherita Pizza", "price": 12.5, "qty": 2}],
    }

    r1 = await client.post("/api/orders", headers=headers, json=payload)
    assert r1.status_code == 201
    o1 = r1.json()
    assert o1["id"]
    assert o1["status"] == "PLACED"
    assert o1["total"] == 25.0

    # Replay with same Idempotency-Key returns same order without duplicate
    r2 = await client.post("/api/orders", headers=headers, json=payload)
    assert r2.status_code == 200
    assert r2.json()["id"] == o1["id"]

    # Same key under a different customer creates a distinct order
    actors2 = await _seed_actors(client, riders=0, restaurants=0, customers=1)
    cust2 = actors2["customers"][0]
    r3 = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust2['token']}",
            "Idempotency-Key": "idem-order-001",
        },
        json=payload,
    )
    assert r3.status_code == 201
    assert r3.json()["id"] != o1["id"]


@pytest.mark.asyncio
async def test_payment_webhook_signatures_replay_and_idempotency(
    client: AsyncClient,
) -> None:
    actors = await _seed_actors(client)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    order_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={"restaurant_id": restaurant["id"], "total": 19.99},
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    # Manual ACCEPTED transition before payment is blocked
    manual_accept = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert manual_accept.status_code == 409
    assert manual_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    event = {
        "id": "evt_pay_001",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 19.99},
    }
    raw = json.dumps(event).encode("utf-8")

    # 1. Missing signature rejected
    no_sig = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json"},
    )
    assert no_sig.status_code == 401
    assert no_sig.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 2. Forged signature rejected
    bad_sig = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": sign_webhook_body(raw, secret="wrong_secret"),
        },
    )
    assert bad_sig.status_code == 401
    assert bad_sig.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 3. Replayed / expired timestamp rejected (>300s old)
    old_ts = int(time.time()) - 600
    expired_sig = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": sign_webhook_body(raw, timestamp=old_ts),
        },
    )
    assert expired_sig.status_code == 401
    assert expired_sig.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"

    # 4. Valid signature accepted & transitions PLACED -> ACCEPTED
    valid_sig = sign_webhook_body(raw)
    ok = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": valid_sig},
    )
    assert ok.status_code == 200
    assert ok.json()["status"] == "processed"
    assert ok.json()["order_status"] == "ACCEPTED"

    # 5. Duplicate event.id is processed idempotently
    dup = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": valid_sig},
    )
    assert dup.status_code == 200
    assert dup.json()["status"] == "duplicate"

    fetched = await client.get(
        f"/api/orders/{order_id}",
        headers={"Authorization": f"Bearer {customer['token']}"},
    )
    assert fetched.status_code == 200
    assert fetched.json()["status"] == "ACCEPTED"
    assert fetched.json()["payment_status"] == "SUCCEEDED"


@pytest.mark.asyncio
async def test_state_machine_illegal_transitions_and_cancel(
    client: AsyncClient,
    realtime_store: InMemoryRealtimeStore,
) -> None:
    actors = await _seed_actors(client)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {customer['token']}"},
            json={"restaurant_id": restaurant["id"], "total": 10.0},
        )
    ).json()["id"]

    # Illegal jump PLACED -> READY
    bad = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "INVALID_TRANSITION"

    # Pay -> ACCEPTED -> READY enqueues async dispatch (never dispatches in HTTP request)
    raw = json.dumps(
        {
            "id": "evt_sm_1",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 10.0},
        }
    ).encode("utf-8")
    pay = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_body(raw)},
    )
    assert pay.status_code == 200

    ready = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"
    assert await realtime_store.dispatch_queue_length() == 1

    # Restaurant can cancel a READY order; after CANCELLED no further transition is allowed
    cancelled = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "CANCELLED", "reason": "Kitchen closed"},
    )
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "CANCELLED"

    after_cancel = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    assert after_cancel.status_code == 409
    assert after_cancel.json()["error"]["code"] == "INVALID_TRANSITION"
