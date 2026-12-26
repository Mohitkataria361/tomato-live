import asyncio
import json
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.deps import get_current_user
from app.core.errors import UnauthorizedError
from app.core.security import decode_access_token
from app.db.models import Order, OrderStatus, User, UserRole
from app.db.redis_store import RealtimeStore, get_realtime_store
from app.db.session import get_db
from app.schemas.common import ErrorResponse
from app.schemas.orders import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.services.orders import (
    build_order_response,
    create_order,
    ensure_order_access,
    fetch_order_with_events,
    transition_order_status,
)

router = APIRouter(
    prefix="/api/orders",
    tags=["Orders"],
    responses={
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)


def _format_sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def _resolve_sse_user(
    request: Request,
    token: str | None,
    db: AsyncSession,
) -> User:
    raw_token: str | None = None
    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        raw_token = auth_header[7:].strip()
    elif token:
        raw_token = token.strip()

    if not raw_token:
        raise UnauthorizedError(message="Missing Bearer token or ?token= query parameter")

    claims = decode_access_token(raw_token)
    try:
        user_id = UUID(str(claims["sub"]))
    except ValueError as exc:
        raise UnauthorizedError(message="Invalid token subject", code="INVALID_TOKEN") from exc

    user = (await db.execute(select(User).where(User.id == user_id))).scalar_one_or_none()
    if user is None:
        raise UnauthorizedError(message="User no longer exists", code="INVALID_TOKEN")
    return user


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order_endpoint(
    payload: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> OrderResponse:
    """Place a new order. Repeated requests with the same Idempotency-Key return the original order."""
    order_resp, created = await create_order(
        db=db,
        store=store,
        current_user=current_user,
        payload=payload,
        idempotency_key=idempotency_key,
    )
    response.status_code = status.HTTP_201_CREATED if created else status.HTTP_200_OK
    return order_resp


@router.get("", response_model=list[OrderResponse])
async def list_orders_endpoint(
    limit: int = Query(default=50, ge=1, le=200),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> list[OrderResponse]:
    stmt = (
        select(Order)
        .options(selectinload(Order.events))
        .order_by(Order.created_at.desc())
        .limit(limit)
    )
    if current_user.role == UserRole.CUSTOMER:
        stmt = stmt.where(Order.customer_id == current_user.id)
    elif current_user.role == UserRole.RESTAURANT:
        stmt = stmt.where(Order.restaurant_id == current_user.id)
    elif current_user.role == UserRole.RIDER:
        stmt = stmt.where(Order.rider_id == current_user.id)

    orders = (await db.execute(stmt)).scalars().all()
    return [await build_order_response(o, store) for o in orders]


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order_endpoint(
    order_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> OrderResponse:
    order = await fetch_order_with_events(db, order_id)
    ensure_order_access(order, current_user)
    return await build_order_response(order, store)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status_endpoint(
    order_id: UUID,
    payload: UpdateOrderStatusRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> OrderResponse:
    """Transition order state enforcing legal state-machine rules and roles."""
    return await transition_order_status(
        db=db,
        store=store,
        order_id=order_id,
        target_status=payload.status,
        current_user=current_user,
        reason=payload.reason,
    )


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: UUID,
    request: Request,
    token: str | None = Query(default=None, description="Optional JWT for EventSource clients"),
    max_events: int | None = Query(
        default=None, ge=1, le=500, description="Optional cap on streamed events (useful for tests)"
    ),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> StreamingResponse:
    """Subscribe to live order status, rider location, and Haversine ETA updates via SSE."""
    user = await _resolve_sse_user(request, token, db)
    order = await fetch_order_with_events(db, order_id)
    ensure_order_access(order, user)
    snapshot = await build_order_response(order, store)

    initial_payload = {
        "order_id": str(snapshot.id),
        "status": snapshot.status.value,
        "payment_status": snapshot.payment_status.value,
        "rider_id": str(snapshot.rider_id) if snapshot.rider_id else None,
        "rider_location": snapshot.rider_location.model_dump() if snapshot.rider_location else None,
        "eta_seconds": snapshot.eta_seconds,
        "distance_meters": snapshot.distance_meters,
        "pickup": {"lat": snapshot.pickup_lat, "lng": snapshot.pickup_lng},
        "dropoff": {"lat": snapshot.dropoff_lat, "lng": snapshot.dropoff_lng},
    }

    async def event_stream() -> AsyncIterator[str]:
        sent = 0
        yield _format_sse("snapshot", initial_payload)
        sent += 1
        if snapshot.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
            return
        if max_events is not None and sent >= max_events:
            return

        async with store.subscribe_order_events(str(order_id)) as messages:
            msg_iter = messages.__aiter__()
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(msg_iter.__anext__(), timeout=15.0)
                except TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                except StopAsyncIteration:
                    break

                event_name = str(event.get("event_type", "update"))
                yield _format_sse(event_name, event)
                sent += 1
                if event.get("status") in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
                    break
                if max_events is not None and sent >= max_events:
                    break

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
