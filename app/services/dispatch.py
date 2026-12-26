import time
from datetime import UTC, datetime, timedelta
from uuid import UUID

from fastapi import status
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError, ConflictError, ForbiddenError, NotFoundError
from app.db.models import Offer, OfferStatus, Order, OrderEvent, OrderStatus, Rider
from app.db.redis_store import RealtimeStore
from app.schemas.riders import (
    OfferActionResponse,
    RiderLocationUpdateRequest,
    RiderLocationUpdateResponse,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.services.orders import _compute_order_eta, as_utc


def utcnow() -> datetime:
    return datetime.now(UTC)


async def update_rider_location(
    db: AsyncSession,
    store: RealtimeStore,
    rider_id: UUID,
    payload: RiderLocationUpdateRequest,
) -> RiderLocationUpdateResponse:
    """Ingest high-frequency rider pings into Redis GEO and broadcast live ETAs.

    We intentionally avoid writing to PostgreSQL on every 5s ping so location writes
    scale in memory at O(log N) via Redis GEOADD + TTL heartbeat keys.
    """
    settings = get_settings()
    now_ts = time.time()
    now_iso = datetime.fromtimestamp(now_ts, tz=UTC).isoformat()
    rid_str = str(rider_id)

    await store.set_rider_location(
        rider_id=rid_str,
        lat=payload.lat,
        lng=payload.lng,
        ttl_seconds=settings.rider_offline_ttl_seconds,
        now_ts=now_ts,
    )

    active_order_ids = await store.get_rider_active_orders(rid_str)
    if not active_order_ids:
        # Lightweight cache warm-up fallback if Redis was flushed/restarted
        res = await db.execute(
            select(Order.id).where(
                Order.rider_id == rider_id,
                Order.status.in_([OrderStatus.READY, OrderStatus.PICKED_UP]),
            )
        )
        for oid in res.scalars().all():
            oid_str = str(oid)
            active_order_ids.add(oid_str)
            await store.add_rider_active_order(rid_str, oid_str)

    notified = 0
    if active_order_ids:
        parsed_ids: list[UUID] = []
        for oid_str in active_order_ids:
            try:
                parsed_ids.append(UUID(oid_str))
            except ValueError:
                await store.remove_rider_active_order(rid_str, oid_str)

        if parsed_ids:
            orders_res = await db.execute(select(Order).where(Order.id.in_(parsed_ids)))
            for order in orders_res.scalars().all():
                if order.status not in (OrderStatus.READY, OrderStatus.PICKED_UP) or (
                    order.rider_id != rider_id
                ):
                    await store.remove_rider_active_order(rid_str, str(order.id))
                    continue

                eta_seconds, distance_meters = _compute_order_eta(order, payload.lat, payload.lng)
                await store.publish_order_event(
                    str(order.id),
                    {
                        "event_type": "location",
                        "order_id": str(order.id),
                        "rider_id": rid_str,
                        "lat": payload.lat,
                        "lng": payload.lng,
                        "eta_seconds": eta_seconds,
                        "distance_meters": distance_meters,
                        "status": order.status.value,
                        "timestamp": now_iso,
                    },
                )
                notified += 1

    return RiderLocationUpdateResponse(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        online=True,
        ttl_seconds=settings.rider_offline_ttl_seconds,
        active_orders_notified=notified,
    )


async def expire_offer_if_needed(
    db: AsyncSession, store: RealtimeStore, offer_id: UUID, now: datetime | None = None
) -> bool:
    """Atomically expire a pending offer past its deadline and re-queue its order."""
    check_now = now or utcnow()
    res = await db.execute(select(Offer).where(Offer.id == offer_id).with_for_update())
    offer = res.scalar_one_or_none()
    if offer is None:
        await store.remove_offer_expiry(str(offer_id))
        return False

    expires_at = as_utc(offer.expires_at)
    if offer.status != OfferStatus.PENDING:
        await store.remove_offer_expiry(str(offer.id))
        return False

    if expires_at is None or expires_at > check_now:
        return False

    offer.status = OfferStatus.EXPIRED
    offer.responded_at = check_now
    order_id = offer.order_id
    await db.commit()

    await store.remove_offer_expiry(str(offer.id))
    await store.enqueue_dispatch(str(order_id))
    return True


async def list_pending_offers_for_rider(
    db: AsyncSession, store: RealtimeStore, rider_id: UUID
) -> RiderOffersResponse:
    now = utcnow()
    res = await db.execute(
        select(Offer)
        .where(Offer.rider_id == rider_id, Offer.status == OfferStatus.PENDING)
        .order_by(Offer.created_at.asc())
    )
    offers = res.scalars().all()
    active: list[RiderOfferItem] = []
    expired_to_requeue: list[str] = []
    changed = False

    for offer in offers:
        expires_at = as_utc(offer.expires_at)
        if expires_at is not None and expires_at <= now:
            offer.status = OfferStatus.EXPIRED
            offer.responded_at = now
            expired_to_requeue.append(str(offer.order_id))
            await store.remove_offer_expiry(str(offer.id))
            changed = True
            continue
        active.append(
            RiderOfferItem(
                offer_id=str(offer.id),
                order_id=str(offer.order_id),
                expires_at=expires_at,
            )
        )

    if changed:
        await db.commit()
        for oid in expired_to_requeue:
            await store.enqueue_dispatch(oid)

    return RiderOffersResponse(offers=active)


async def accept_offer(
    db: AsyncSession,
    store: RealtimeStore,
    rider_id: UUID,
    offer_id: UUID,
) -> OfferActionResponse:
    """Atomically accept a dispatch offer with zero double assignment and capacity safety.

    Uses a single database transaction with:
    1. SELECT ... FOR UPDATE on offers
    2. Conditional UPDATE orders SET rider_id = :rider_id WHERE id = :order_id AND rider_id IS NULL
    3. Conditional UPDATE riders SET active_orders = active_orders + 1 WHERE active_orders < capacity
    4. Partial unique index uq_offers_one_accepted_per_order as a final DB-level safety belt
    """
    now = utcnow()

    offer_res = await db.execute(select(Offer).where(Offer.id == offer_id).with_for_update())
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise NotFoundError(message="Offer not found", code="OFFER_NOT_FOUND")

    if offer.rider_id != rider_id:
        raise ForbiddenError(message="This offer does not belong to you")

    if offer.status == OfferStatus.EXPIRED:
        raise AppError(
            code="OFFER_EXPIRED",
            message="This offer has already expired",
            status_code=status.HTTP_410_GONE,
        )
    if offer.status != OfferStatus.PENDING:
        raise ConflictError(
            message=f"Offer is no longer pending (current status: {offer.status.value})",
            code="OFFER_NOT_PENDING",
        )

    expires_at = as_utc(offer.expires_at)
    if expires_at is not None and now > expires_at:
        offer.status = OfferStatus.EXPIRED
        offer.responded_at = now
        order_id = offer.order_id
        await db.commit()
        await store.remove_offer_expiry(str(offer.id))
        await store.enqueue_dispatch(str(order_id))
        raise AppError(
            code="OFFER_EXPIRED",
            message="Offer acceptance window (30s) has expired; order re-queued for next rider",
            status_code=status.HTTP_410_GONE,
        )

    # Atomic conditional claim on the order
    order_claim = await db.execute(
        update(Order)
        .where(
            Order.id == offer.order_id,
            Order.rider_id.is_(None),
            Order.status == OrderStatus.READY,
        )
        .values(rider_id=rider_id, updated_at=now)
        .returning(Order.id)
    )
    if order_claim.scalar_one_or_none() is None:
        offer.status = OfferStatus.CANCELLED
        offer.responded_at = now
        await db.commit()
        await store.remove_offer_expiry(str(offer.id))
        raise ConflictError(
            message="Order has already been assigned to another rider or is no longer READY",
            code="ORDER_ALREADY_ASSIGNED",
        )

    # Atomic conditional capacity increment on the rider
    rider_claim = await db.execute(
        update(Rider)
        .where(Rider.id == rider_id, Rider.active_orders < Rider.capacity)
        .values(active_orders=Rider.active_orders + 1)
        .returning(Rider.active_orders, Rider.capacity)
    )
    rider_row = rider_claim.first()
    if rider_row is None:
        # Roll back the order claim atomically!
        await db.rollback()
        raise ConflictError(
            message="Rider is already at maximum active order capacity",
            code="RIDER_AT_CAPACITY",
        )

    new_active_orders, capacity = int(rider_row[0]), int(rider_row[1])

    offer.status = OfferStatus.ACCEPTED
    offer.responded_at = now

    # Cancel any other pending offers for this order
    other_pending_res = await db.execute(
        select(Offer.id).where(
            Offer.order_id == offer.order_id,
            Offer.id != offer.id,
            Offer.status == OfferStatus.PENDING,
        )
    )
    other_pending_ids = [str(oid) for oid in other_pending_res.scalars().all()]
    if other_pending_ids:
        await db.execute(
            update(Offer)
            .where(
                Offer.order_id == offer.order_id,
                Offer.id != offer.id,
                Offer.status == OfferStatus.PENDING,
            )
            .values(status=OfferStatus.CANCELLED, responded_at=now)
        )

    db.add(
        OrderEvent(
            order_id=offer.order_id,
            event_type="rider_assigned",
            from_status=OrderStatus.READY.value,
            to_status=OrderStatus.READY.value,
            actor_id=rider_id,
            payload={"offer_id": str(offer.id), "rider_id": str(rider_id)},
            created_at=now,
        )
    )

    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise ConflictError(
            message="Order was concurrently claimed by another rider",
            code="ORDER_ALREADY_ASSIGNED",
        ) from exc

    # Post-commit Redis updates & live notification
    await store.remove_offer_expiry(str(offer.id))
    for oid in other_pending_ids:
        await store.remove_offer_expiry(oid)
    await store.add_rider_active_order(str(rider_id), str(offer.order_id))

    order_row = (
        await db.execute(select(Order).where(Order.id == offer.order_id))
    ).scalar_one_or_none()
    loc = await store.get_rider_location(str(rider_id))
    eta_seconds = None
    distance_meters = None
    if order_row is not None and loc is not None:
        eta_seconds, distance_meters = _compute_order_eta(order_row, loc["lat"], loc["lng"])

    await store.publish_order_event(
        str(offer.order_id),
        {
            "event_type": "rider_assigned",
            "order_id": str(offer.order_id),
            "rider_id": str(rider_id),
            "offer_id": str(offer.id),
            "status": OrderStatus.READY.value,
            "lat": loc["lat"] if loc else None,
            "lng": loc["lng"] if loc else None,
            "eta_seconds": eta_seconds,
            "distance_meters": distance_meters,
            "timestamp": now.isoformat(),
        },
    )

    return OfferActionResponse(
        offer_id=offer.id,
        order_id=offer.order_id,
        rider_id=rider_id,
        status=OfferStatus.ACCEPTED.value,
        order_status=OrderStatus.READY.value,
        active_orders=new_active_orders,
        capacity=capacity,
    )


async def reject_offer(
    db: AsyncSession,
    store: RealtimeStore,
    rider_id: UUID,
    offer_id: UUID,
) -> OfferActionResponse:
    now = utcnow()
    offer_res = await db.execute(select(Offer).where(Offer.id == offer_id).with_for_update())
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise NotFoundError(message="Offer not found", code="OFFER_NOT_FOUND")
    if offer.rider_id != rider_id:
        raise ForbiddenError(message="This offer does not belong to you")
    if offer.status != OfferStatus.PENDING:
        raise ConflictError(
            message=f"Offer is no longer pending (current status: {offer.status.value})",
            code="OFFER_NOT_PENDING",
        )

    offer.status = OfferStatus.REJECTED
    offer.responded_at = now
    order_id = offer.order_id
    await db.commit()

    await store.remove_offer_expiry(str(offer.id))
    await store.enqueue_dispatch(str(order_id))

    return OfferActionResponse(
        offer_id=offer.id,
        order_id=order_id,
        rider_id=rider_id,
        status=OfferStatus.REJECTED.value,
    )


async def create_dispatch_offer_for_order(
    db: AsyncSession,
    store: RealtimeStore,
    order_id: UUID,
    now_ts: float | None = None,
) -> Offer | None:
    """Select nearest eligible online rider and create a 30s pending offer.

    Uses expanding search radius (surge-aware) and scores candidates by distance
    plus a light active-order load penalty so idle riders are preferred while
    riders with spare capacity still serve demand during surges.
    """
    settings = get_settings()
    now = datetime.fromtimestamp(now_ts, tz=UTC) if now_ts is not None else utcnow()

    order_res = await db.execute(select(Order).where(Order.id == order_id))
    order = order_res.scalar_one_or_none()
    if order is None or order.status != OrderStatus.READY or order.rider_id is not None:
        return None

    # Check if there is already an active (non-expired) pending offer
    pending_res = await db.execute(
        select(Offer).where(Offer.order_id == order_id, Offer.status == OfferStatus.PENDING)
    )
    for existing in pending_res.scalars().all():
        exp = as_utc(existing.expires_at)
        if exp is not None and exp > now:
            return existing
        existing.status = OfferStatus.EXPIRED
        existing.responded_at = now
        await store.remove_offer_expiry(str(existing.id))

    # Avoid re-offering immediately to riders who already received an offer for this order
    tried_res = await db.execute(
        select(Offer.rider_id).where(
            Offer.order_id == order_id,
            Offer.status.in_([OfferStatus.REJECTED, OfferStatus.EXPIRED, OfferStatus.PENDING]),
        )
    )
    already_tried = {rid for rid in tried_res.scalars().all()}

    # Surge-aware radius: widen search immediately when queue depth is elevated
    q_len = await store.dispatch_queue_length()
    radii = [settings.dispatch_initial_radius_km, 10.0, settings.dispatch_max_radius_km]
    if q_len > 20:
        radii = [10.0, settings.dispatch_max_radius_km]

    selected_rider: Rider | None = None
    for radius in sorted(set(radii)):
        nearby = await store.find_nearby_online_riders(
            lat=order.pickup_lat,
            lng=order.pickup_lng,
            radius_km=radius,
            limit=50,
            now_ts=now_ts,
        )
        if not nearby:
            continue

        dist_by_id: dict[UUID, float] = {}
        for rid_str, dist_km in nearby:
            try:
                rid = UUID(rid_str)
            except ValueError:
                continue
            if rid in already_tried:
                continue
            dist_by_id[rid] = dist_km

        if not dist_by_id:
            continue

        riders_res = await db.execute(
            select(Rider).where(
                Rider.id.in_(list(dist_by_id.keys())),
                Rider.is_available.is_(True),
                Rider.active_orders < Rider.capacity,
            )
        )
        eligible = riders_res.scalars().all()
        if eligible:
            # Surge-aware score: distance + small load penalty (0.25 km per active order)
            eligible.sort(key=lambda r: dist_by_id[r.id] + (0.25 * r.active_orders))
            selected_rider = eligible[0]
            break

    if selected_rider is None:
        # Flush any lazily expired offers from above
        await db.commit()
        return None

    expires_at = now + timedelta(seconds=settings.offer_timeout_seconds)
    offer = Offer(
        order_id=order.id,
        rider_id=selected_rider.id,
        status=OfferStatus.PENDING,
        expires_at=expires_at,
        created_at=now,
    )
    db.add(offer)
    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="offer_sent",
            from_status=OrderStatus.READY.value,
            to_status=OrderStatus.READY.value,
            payload={
                "rider_id": str(selected_rider.id),
                "expires_at": expires_at.isoformat(),
            },
            created_at=now,
        )
    )
    await db.commit()
    await db.refresh(offer)

    await store.schedule_offer_expiry(str(offer.id), expires_at.timestamp())
    await store.publish_rider_event(
        str(selected_rider.id),
        {
            "event_type": "offer_created",
            "offer_id": str(offer.id),
            "order_id": str(order.id),
            "expires_at": expires_at.isoformat(),
        },
    )
    return offer
