import asyncio
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import Offer, OfferStatus, Order, Rider
from app.db.redis_store import InMemoryRealtimeStore
from tests.conftest import sign_webhook_body


async def _make_ready_order(client: AsyncClient, cust_token: str, rest_id: str, rest_token: str, evt_id: str) -> str:
    oid = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}"},
            json={"restaurant_id": rest_id, "total": 20.0},
        )
    ).json()["id"]
    raw = json.dumps(
        {
            "id": evt_id,
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": 20.0},
        }
    ).encode("utf-8")
    await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook_body(raw)},
    )
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest_token}"},
        json={"status": "READY"},
    )
    return oid


@pytest.mark.asyncio
async def test_parallel_accept_race_zero_double_assignment(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """G1: Multiple riders racing to accept the same order -> exactly ONE succeeds."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 5,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    riders = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_id = await _make_ready_order(client, cust["token"], rest["id"], rest["token"], "evt_race_1")

    # Seed competing PENDING offers for all 5 riders pointing at the same order
    offer_ids: list[str] = []
    expires = datetime.now(UTC) + timedelta(seconds=30)
    async with test_session_factory() as session:
        for r in riders:
            off = Offer(
                order_id=UUID(order_id),
                rider_id=UUID(r["id"]),
                status=OfferStatus.PENDING,
                expires_at=expires,
            )
            session.add(off)
            await session.flush()
            offer_ids.append(str(off.id))
        await session.commit()

    # Fire all 5 accept calls concurrently
    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/offers/{oid}/accept",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            for r, oid in zip(riders, offer_ids, strict=True)
        ]
    )

    codes = [resp.status_code for resp in responses]
    assert codes.count(200) == 1, f"Expected exactly 1 winner, got status codes: {codes}"
    assert all(c in (200, 409) for c in codes)

    # Verify DB invariants
    async with test_session_factory() as session:
        accepted_offers = (
            await session.execute(
                select(Offer).where(
                    Offer.order_id == UUID(order_id), Offer.status == OfferStatus.ACCEPTED
                )
            )
        ).scalars().all()
        assert len(accepted_offers) == 1

        order = await session.get(Order, UUID(order_id))
        assert order is not None and order.rider_id == accepted_offers[0].rider_id


@pytest.mark.asyncio
async def test_parallel_accept_race_rider_capacity_never_exceeded(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """G1: One rider with capacity=1 racing to accept 3 orders -> exactly ONE succeeds."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_ids = [
        await _make_ready_order(client, cust["token"], rest["id"], rest["token"], f"evt_cap_{i}")
        for i in range(3)
    ]

    offer_ids: list[str] = []
    expires = datetime.now(UTC) + timedelta(seconds=30)
    async with test_session_factory() as session:
        for oid in order_ids:
            off = Offer(
                order_id=UUID(oid),
                rider_id=UUID(rider["id"]),
                status=OfferStatus.PENDING,
                expires_at=expires,
            )
            session.add(off)
            await session.flush()
            offer_ids.append(str(off.id))
        await session.commit()

    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for off_id in offer_ids
        ]
    )
    codes = [resp.status_code for resp in responses]
    assert codes.count(200) == 1, f"Expected exactly 1 accepted order, got {codes}"
    assert codes.count(409) == 2

    async with test_session_factory() as session:
        rider_row = await session.get(Rider, UUID(rider["id"]))
        assert rider_row is not None
        assert rider_row.active_orders == 1

        assigned = (
            await session.execute(
                select(Order).where(Order.rider_id == UUID(rider["id"]))
            )
        ).scalars().all()
        assert len(assigned) == 1


@pytest.mark.asyncio
async def test_concurrent_idempotent_order_creation(
    client: AsyncClient,
    test_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """G1: Concurrent POST /api/orders with identical Idempotency-Key create only ONE row."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 0,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    headers = {
        "Authorization": f"Bearer {cust['token']}",
        "Idempotency-Key": "concurrent-idem-xyz",
    }
    payload = {"restaurant_id": rest["id"], "total": 42.0}

    responses = await asyncio.gather(
        *[client.post("/api/orders", headers=headers, json=payload) for _ in range(5)]
    )
    order_ids = {r.json()["id"] for r in responses}
    assert all(r.status_code in (200, 201) for r in responses)
    assert len(order_ids) == 1

    async with test_session_factory() as session:
        rows = (
            await session.execute(
                select(Order).where(Order.idempotency_key == "concurrent-idem-xyz")
            )
        ).scalars().all()
        assert len(rows) == 1
