import json
import time
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import Offer, OfferStatus
from app.db.redis_store import InMemoryRealtimeStore
from app.workers.dispatch_worker import DispatchWorker
from tests.conftest import sign_webhook_body


async def _create_ready_order(client: AsyncClient, customer_token: str, restaurant_id: str, restaurant_token: str, event_id: str) -> str:
    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {customer_token}"},
            json={"restaurant_id": restaurant_id, "total": 15.0},
        )
    ).json()["id"]

    raw = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 15.0},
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
        headers={"Authorization": f"Bearer {restaurant_token}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    return order_id


@pytest.mark.asyncio
async def test_offline_rider_excluded_and_nearest_dispatch_accept_lifecycle(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    realtime_store: InMemoryRealtimeStore,
) -> None:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    actors = resp.json()
    rider_offline, rider_near, rider_far = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Put offline rider closest, then expire its 60s heartbeat
    await realtime_store.set_rider_location(
        rider_offline["id"], 12.9716, 77.5946, ttl_seconds=60, now_ts=time.time() - 120
    )
    # Near rider pings live via HTTP endpoint
    await client.post(
        f"/api/riders/{rider_near['id']}/location",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
        json={"lat": 12.9720, "lng": 77.5950},
    )
    # Far rider pings live ~2km away
    await client.post(
        f"/api/riders/{rider_far['id']}/location",
        headers={"Authorization": f"Bearer {rider_far['token']}"},
        json={"lat": 12.9900, "lng": 77.6100},
    )

    order_id = await _create_ready_order(client, cust["token"], rest["id"], rest["token"], "evt_d1")
    worker = DispatchWorker(session_factory=test_session_factory, store=realtime_store)
    dispatched = await worker.process_one_order(order_id)
    assert dispatched is True

    # Offline rider must NOT have received an offer; near rider must have it
    off_offers = await client.get(
        f"/api/riders/{rider_offline['id']}/offers",
        headers={"Authorization": f"Bearer {rider_offline['token']}"},
    )
    assert off_offers.json()["offers"] == []

    near_offers = await client.get(
        f"/api/riders/{rider_near['id']}/offers",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
    )
    assert len(near_offers.json()["offers"]) == 1
    offer = near_offers.json()["offers"][0]
    assert offer["order_id"] == order_id

    # Accept offer
    acc = await client.post(
        f"/api/riders/{rider_near['id']}/offers/{offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["active_orders"] == 1

    # Rider location ping updates live ETA on order
    ping = await client.post(
        f"/api/riders/{rider_near['id']}/location",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
        json={"lat": 12.9750, "lng": 77.5980},
    )
    assert ping.status_code == 200
    assert ping.json()["active_orders_notified"] == 1

    order_view = (
        await client.get(
            f"/api/orders/{order_id}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    assert order_view["rider_id"] == rider_near["id"]
    assert isinstance(order_view["eta_seconds"], int)
    assert order_view["eta_seconds"] > 0

    # Complete pickup -> delivery frees rider capacity
    picked = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert picked.status_code == 200
    delivered = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rider_near['token']}"},
        json={"status": "DELIVERED"},
    )
    assert delivered.status_code == 200
    assert delivered.json()["eta_seconds"] == 0


@pytest.mark.asyncio
async def test_accept_after_30s_timeout_rejected_and_requeued_to_next_rider(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    realtime_store: InMemoryRealtimeStore,
) -> None:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    actors = resp.json()
    rider1, rider2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    await client.post(
        f"/api/riders/{rider1['id']}/location",
        headers={"Authorization": f"Bearer {rider1['token']}"},
        json={"lat": 12.9716, "lng": 77.5946},
    )
    await client.post(
        f"/api/riders/{rider2['id']}/location",
        headers={"Authorization": f"Bearer {rider2['token']}"},
        json={"lat": 12.9800, "lng": 77.6000},
    )

    order_id = await _create_ready_order(client, cust["token"], rest["id"], rest["token"], "evt_exp")
    worker = DispatchWorker(session_factory=test_session_factory, store=realtime_store)
    assert await worker.process_one_order(order_id) is True

    r1_offers = (
        await client.get(
            f"/api/riders/{rider1['id']}/offers",
            headers={"Authorization": f"Bearer {rider1['token']}"},
        )
    ).json()["offers"]
    assert len(r1_offers) == 1
    offer1_id = r1_offers[0]["offer_id"]

    # Force offer1 past its 30s expiration deadline
    past_time = datetime.now(UTC) - timedelta(seconds=5)
    async with test_session_factory() as session:
        await session.execute(
            update(Offer).where(Offer.id == UUID(offer1_id)).values(expires_at=past_time)
        )
        await session.commit()

    # Rider 1 attempts to accept after timeout -> 410 Gone and re-queued!
    late_accept = await client.post(
        f"/api/riders/{rider1['id']}/offers/{offer1_id}/accept",
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    assert late_accept.status_code == 410
    assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

    # Worker picks up re-queued order and offers to rider 2
    requeued_id = await realtime_store.dequeue_dispatch(timeout_seconds=0.5)
    assert requeued_id == order_id
    assert await worker.process_one_order(requeued_id) is True

    r2_offers = (
        await client.get(
            f"/api/riders/{rider2['id']}/offers",
            headers={"Authorization": f"Bearer {rider2['token']}"},
        )
    ).json()["offers"]
    assert len(r2_offers) == 1
    assert r2_offers[0]["order_id"] == order_id

    # Verify offer1 is EXPIRED in DB
    async with test_session_factory() as session:
        o1 = await session.get(Offer, UUID(offer1_id))
        assert o1 is not None and o1.status == OfferStatus.EXPIRED


@pytest.mark.asyncio
async def test_sse_tracking_snapshot_stream(client: AsyncClient) -> None:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    actors = resp.json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"restaurant_id": rest["id"], "total": 9.5},
        )
    ).json()["id"]

    # SSE endpoint supports ?token= query param (for browser EventSource) and sends snapshot
    async with client.stream(
        "GET", f"/api/orders/{order_id}/track?token={cust['token']}&max_events=1"
    ) as stream:
        assert stream.status_code == 200
        assert "text/event-stream" in stream.headers["content-type"]
        body = (await stream.aread()).decode("utf-8")
        assert "event: snapshot" in body
        assert order_id in body
        assert "PLACED" in body
