from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from uuid import UUID

from fastapi import status
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import get_settings
from app.core.errors import AppError, ConflictError, ForbiddenError, NotFoundError
from app.core.geo import estimate_eta_seconds
from app.db.models import (
    Customer,
    Offer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
    User,
    UserRole,
)
from app.db.redis_store import RealtimeStore
from app.schemas.orders import CreateOrderRequest, OrderResponse, RiderLocationSnapshot

# Legal transitions for the order state machine.
ALLOWED_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED, OrderStatus.CANCELLED},
    OrderStatus.ACCEPTED: {OrderStatus.READY, OrderStatus.CANCELLED},
    OrderStatus.READY: {OrderStatus.PICKED_UP, OrderStatus.CANCELLED},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}


def utcnow() -> datetime:
    return datetime.now(UTC)


def as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _compute_total(items: list[dict[str, Any]], explicit_total: float | None) -> Decimal:
    if explicit_total is not None:
        return Decimal(str(explicit_total)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    computed = Decimal("0.00")
    for item in items:
        price = item.get("price")
        if price is None:
            continue
        qty = item.get("quantity", item.get("qty", 1))
        try:
            computed += Decimal(str(price)) * Decimal(str(qty))
        except Exception as exc:
            raise AppError(
                code="INVALID_ITEM_PRICE",
                message="Order item price and quantity must be numeric",
                status_code=status.HTTP_400_BAD_REQUEST,
            ) from exc
    if computed < 0:
        raise AppError(
            code="INVALID_TOTAL",
            message="Order total cannot be negative",
            status_code=status.HTTP_400_BAD_REQUEST,
        )
    return computed.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def ensure_order_access(order: Order, user: User) -> None:
    if user.role == UserRole.ADMIN:
        return
    if user.role == UserRole.CUSTOMER and order.customer_id == user.id:
        return
    if user.role == UserRole.RESTAURANT and order.restaurant_id == user.id:
        return
    if user.role == UserRole.RIDER and order.rider_id == user.id:
        return
    raise ForbiddenError(message="You do not have access to this order")


def _compute_order_eta(
    order: Order, rider_lat: float, rider_lng: float
) -> tuple[int | None, int | None]:
    settings = get_settings()
    if order.status == OrderStatus.READY:
        return estimate_eta_seconds(
            rider_lat,
            rider_lng,
            order.pickup_lat,
            order.pickup_lng,
            avg_speed_kmh=settings.avg_city_speed_kmh,
            buffer_seconds=settings.pickup_buffer_seconds,
        )
    if order.status == OrderStatus.PICKED_UP:
        return estimate_eta_seconds(
            rider_lat,
            rider_lng,
            order.dropoff_lat,
            order.dropoff_lng,
            avg_speed_kmh=settings.avg_city_speed_kmh,
            buffer_seconds=0,
        )
    if order.status == OrderStatus.DELIVERED:
        return 0, 0
    return None, None


async def build_order_response(order: Order, store: RealtimeStore) -> OrderResponse:
    eta_seconds: int | None = None
    distance_meters: int | None = None
    rider_loc_snapshot: RiderLocationSnapshot | None = None

    if order.rider_id is not None:
        rid_str = str(order.rider_id)
        loc = await store.get_rider_location(rid_str)
        online = await store.is_rider_online(rid_str)
        if loc is not None:
            rider_loc_snapshot = RiderLocationSnapshot(
                lat=loc["lat"],
                lng=loc["lng"],
                online=online,
                updated_at=loc.get("updated_at"),
            )
            eta_seconds, distance_meters = _compute_order_eta(order, loc["lat"], loc["lng"])

    resp = OrderResponse.model_validate(order)
    resp.eta_seconds = eta_seconds
    resp.distance_meters = distance_meters
    resp.rider_location = rider_loc_snapshot
    return resp


async def fetch_order_with_events(db: AsyncSession, order_id: UUID) -> Order:
    result = await db.execute(
        select(Order).options(selectinload(Order.events)).where(Order.id == order_id)
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise NotFoundError(message="Order not found", code="ORDER_NOT_FOUND")
    return order


async def create_order(
    db: AsyncSession,
    store: RealtimeStore,
    current_user: User,
    payload: CreateOrderRequest,
    idempotency_key: str | None,
) -> tuple[OrderResponse, bool]:
    """Create a new order idempotently. Returns (OrderResponse, created)."""
    if current_user.role not in (UserRole.CUSTOMER, UserRole.ADMIN):
        raise ForbiddenError(message="Only customers or admins can place orders")

    customer_id = current_user.id
    if current_user.role == UserRole.ADMIN and payload.customer_id is not None:
        customer_id = payload.customer_id
    elif current_user.role == UserRole.CUSTOMER and payload.customer_id is not None:
        if payload.customer_id != current_user.id:
            raise ForbiddenError(message="Cannot place an order for another customer")

    norm_key = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
    if norm_key is not None:
        existing_res = await db.execute(
            select(Order)
            .options(selectinload(Order.events))
            .where(Order.customer_id == customer_id, Order.idempotency_key == norm_key)
        )
        existing = existing_res.scalar_one_or_none()
        if existing is not None:
            return await build_order_response(existing, store), False

    customer = (
        await db.execute(select(Customer).where(Customer.id == customer_id))
    ).scalar_one_or_none()
    if customer is None:
        raise NotFoundError(message="Customer not found", code="CUSTOMER_NOT_FOUND")

    restaurant = (
        await db.execute(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    ).scalar_one_or_none()
    if restaurant is None:
        raise NotFoundError(message="Restaurant not found", code="RESTAURANT_NOT_FOUND")

    if payload.dropoff is not None:
        dropoff_lat, dropoff_lng = payload.dropoff.lat, payload.dropoff.lng
    elif payload.dropoff_lat is not None and payload.dropoff_lng is not None:
        dropoff_lat, dropoff_lng = payload.dropoff_lat, payload.dropoff_lng
    elif customer.default_lat is not None and customer.default_lng is not None:
        dropoff_lat, dropoff_lng = customer.default_lat, customer.default_lng
    else:
        dropoff_lat, dropoff_lng = restaurant.lat, restaurant.lng

    total = _compute_total(payload.items, payload.total)
    now = utcnow()
    order = Order(
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED,
        payment_status=PaymentStatus.PENDING,
        items=payload.items,
        total=total,
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        idempotency_key=norm_key,
        created_at=now,
        updated_at=now,
    )
    db.add(order)
    try:
        await db.flush()
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="order_created",
                from_status=None,
                to_status=OrderStatus.PLACED.value,
                actor_id=current_user.id,
                payload={"total": float(total), "idempotency_key": norm_key},
                created_at=now,
            )
        )
        await db.commit()
    except IntegrityError:
        await db.rollback()
        if norm_key is not None:
            existing_res = await db.execute(
                select(Order)
                .options(selectinload(Order.events))
                .where(Order.customer_id == customer_id, Order.idempotency_key == norm_key)
            )
            existing = existing_res.scalar_one_or_none()
            if existing is not None:
                return await build_order_response(existing, store), False
        raise ConflictError(message="Order conflict during creation", code="ORDER_CONFLICT")

    loaded = await fetch_order_with_events(db, order.id)
    await store.publish_order_event(
        str(loaded.id),
        {
            "event_type": "status",
            "order_id": str(loaded.id),
            "status": loaded.status.value,
            "payment_status": loaded.payment_status.value,
            "timestamp": now.isoformat(),
        },
    )
    return await build_order_response(loaded, store), True


def _check_transition_authorization(
    order: Order, target_status: OrderStatus, user: User
) -> None:
    if user.role == UserRole.ADMIN:
        return

    if target_status == OrderStatus.ACCEPTED:
        # Order acceptance happens strictly through the verified payment webhook.
        raise ForbiddenError(
            message="Orders are accepted only after payment succeeds via the payment webhook",
            code="PAYMENT_REQUIRED",
        )

    if target_status == OrderStatus.READY:
        if user.role != UserRole.RESTAURANT or order.restaurant_id != user.id:
            raise ForbiddenError(
                message="Only the order's restaurant or an admin can mark an order READY"
            )
        return

    if target_status in (OrderStatus.PICKED_UP, OrderStatus.DELIVERED):
        if user.role != UserRole.RIDER or order.rider_id != user.id:
            raise ForbiddenError(
                message="Only the assigned rider or an admin can update pickup/delivery status"
            )
        return

    if target_status == OrderStatus.CANCELLED:
        if order.status == OrderStatus.PLACED:
            is_owner = (
                (user.role == UserRole.CUSTOMER and order.customer_id == user.id)
                or (user.role == UserRole.RESTAURANT and order.restaurant_id == user.id)
            )
            if not is_owner:
                raise ForbiddenError(message="Not permitted to cancel this order")
            return
        if order.status == OrderStatus.ACCEPTED:
            is_owner = (
                (user.role == UserRole.CUSTOMER and order.customer_id == user.id)
                or (user.role == UserRole.RESTAURANT and order.restaurant_id == user.id)
            )
            if not is_owner:
                raise ForbiddenError(message="Not permitted to cancel this order")
            return
        if order.status == OrderStatus.READY:
            if user.role != UserRole.RESTAURANT or order.restaurant_id != user.id:
                raise ForbiddenError(
                    message="Only the restaurant or an admin can cancel a READY order"
                )
            return


async def transition_order_status(
    db: AsyncSession,
    store: RealtimeStore,
    order_id: UUID,
    target_status: OrderStatus,
    current_user: User,
    reason: str | None = None,
) -> OrderResponse:
    """Enforce order state machine with row-level lock and async dispatch enqueue."""
    result = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = result.scalar_one_or_none()
    if order is None:
        raise NotFoundError(message="Order not found", code="ORDER_NOT_FOUND")

    ensure_order_access(order, current_user)
    current_status = order.status

    if target_status == OrderStatus.ACCEPTED:
        if order.payment_status != PaymentStatus.SUCCEEDED:
            raise ConflictError(
                message="Cannot accept order before payment succeeds",
                code="PAYMENT_REQUIRED",
            )
        if current_user.role != UserRole.ADMIN:
            raise ForbiddenError(
                message="Orders are accepted via the payment webhook",
                code="PAYMENT_REQUIRED",
            )

    allowed = ALLOWED_TRANSITIONS.get(current_status, set())
    if target_status not in allowed:
        raise ConflictError(
            message=f"Cannot transition order from {current_status.value} to {target_status.value}",
            code="INVALID_TRANSITION",
        )

    _check_transition_authorization(order, target_status, current_user)

    now = utcnow()
    released_rider_id: UUID | None = None
    cancelled_offer_ids: list[str] = []

    order.status = target_status
    order.updated_at = now
    if target_status == OrderStatus.ACCEPTED:
        order.accepted_at = now
    elif target_status == OrderStatus.READY:
        order.ready_at = now
    elif target_status == OrderStatus.PICKED_UP:
        order.picked_up_at = now
    elif target_status == OrderStatus.DELIVERED:
        order.delivered_at = now
        if order.rider_id is not None:
            released_rider_id = order.rider_id
            await db.execute(
                update(Rider)
                .where(Rider.id == order.rider_id, Rider.active_orders > 0)
                .values(active_orders=Rider.active_orders - 1)
            )
    elif target_status == OrderStatus.CANCELLED:
        order.cancelled_at = now
        if order.rider_id is not None:
            released_rider_id = order.rider_id
            await db.execute(
                update(Rider)
                .where(Rider.id == order.rider_id, Rider.active_orders > 0)
                .values(active_orders=Rider.active_orders - 1)
            )
        pending_res = await db.execute(
            select(Offer.id).where(Offer.order_id == order.id, Offer.status == OfferStatus.PENDING)
        )
        cancelled_offer_ids = [str(oid) for oid in pending_res.scalars().all()]
        if cancelled_offer_ids:
            await db.execute(
                update(Offer)
                .where(Offer.order_id == order.id, Offer.status == OfferStatus.PENDING)
                .values(status=OfferStatus.CANCELLED, responded_at=now)
            )

    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="status_changed",
            from_status=current_status.value,
            to_status=target_status.value,
            actor_id=current_user.id,
            payload={"reason": reason} if reason else {},
            created_at=now,
        )
    )

    await db.commit()

    # Post-commit Redis side effects (never run dispatch inside the HTTP request)
    for oid in cancelled_offer_ids:
        await store.remove_offer_expiry(oid)

    if released_rider_id is not None:
        await store.remove_rider_active_order(str(released_rider_id), str(order.id))

    if target_status == OrderStatus.READY and order.rider_id is None:
        await store.enqueue_dispatch(str(order.id))

    loaded = await fetch_order_with_events(db, order.id)
    response = await build_order_response(loaded, store)

    await store.publish_order_event(
        str(loaded.id),
        {
            "event_type": "status",
            "order_id": str(loaded.id),
            "from_status": current_status.value,
            "status": target_status.value,
            "rider_id": str(loaded.rider_id) if loaded.rider_id else None,
            "eta_seconds": response.eta_seconds,
            "distance_meters": response.distance_meters,
            "timestamp": now.isoformat(),
        },
    )
    return response
