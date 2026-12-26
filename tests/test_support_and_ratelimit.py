import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.models import Offer, OfferStatus, Order
from app.db.redis_store import InMemoryRealtimeStore
from tests.conftest import sign_webhook_body


@pytest.mark.asyncio
async def test_ai_support_grounded_answers_and_delay_classification(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
    realtime_store: InMemoryRealtimeStore,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust1, cust2 = actors["customers"]
    rider = actors["riders"][0]

    order_id = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust1['token']}"},
            json={"restaurant_id": rest["id"], "total": 18.0},
        )
    ).json()["id"]

    # Other customer cannot query someone else's order
    forbidden = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust2['token']}"},
        json={"order_id": order_id, "question": "where is my order?"},
    )
    assert forbidden.status_code == 403

    # 1. Unpaid order -> PAYMENT_PENDING
    ask1 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust1['token']}"},
        json={"order_id": order_id, "question": "where is my order?"},
    )
    assert ask1.status_code == 200
    body1 = ask1.json()
    assert body1["status"] == "PLACED"
    assert body1["delay_reason"] == "PAYMENT_PENDING"
    assert "get_order_status" in body1["tools_called"]
    assert "classify_delay" in body1["tools_called"]
    assert "PLACED" in body1["answer"]

    # 2. Pay order & age accepted_at > 15 min -> RESTAURANT_PREP_DELAY
    raw = json.dumps(
        {
            "id": "evt_sup_1",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 18.0},
        }
    ).encode("utf-8")
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_body(raw)},
    )
    async with test_session_factory() as session:
        await session.execute(
            update(Order)
            .where(Order.id == UUID(order_id))
            .values(accepted_at=datetime.now(UTC) - timedelta(minutes=22))
        )
        await session.commit()

    ask2 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust1['token']}"},
        json={"question": f"why is order {order_id} late?"},
    )
    assert ask2.status_code == 200
    assert ask2.json()["delay_reason"] == "RESTAURANT_PREP_DELAY"
    assert ask2.json()["status"] == "ACCEPTED"

    # 3. READY with expired offer and no rider -> NO_RIDER_AVAILABLE
    await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    async with test_session_factory() as session:
        session.add(
            Offer(
                order_id=UUID(order_id),
                rider_id=UUID(rider["id"]),
                status=OfferStatus.EXPIRED,
                expires_at=datetime.now(UTC) - timedelta(seconds=10),
            )
        )
        await session.commit()

    delay = await client.get(
        f"/api/support/orders/{order_id}/delay",
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert delay.status_code == 200
    assert delay.json()["delay_reason"] == "NO_RIDER_AVAILABLE"
    assert delay.json()["signals"]["expired_offers"] == 1


@pytest.mark.asyncio
async def test_sliding_window_rate_limit_bonus(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RATE_LIMIT_ENABLED", "true")
    monkeypatch.setenv("RATE_LIMIT_DEFAULT_PER_MINUTE", "3")
    get_settings.cache_clear()

    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 0,
                "restaurants": 0,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    cust = actors["customers"][0]
    headers = {"Authorization": f"Bearer {cust['token']}"}

    for i in range(3):
        resp = await client.get("/api/orders", headers=headers)
        assert resp.status_code == 200
        assert resp.headers["X-RateLimit-Limit"] == "3"
        assert resp.headers["X-RateLimit-Remaining"] == str(2 - i)

    blocked = await client.get("/api/orders", headers=headers)
    assert blocked.status_code == 429
    assert blocked.json()["error"]["code"] == "RATE_LIMITED"
    assert "Retry-After" in blocked.headers
