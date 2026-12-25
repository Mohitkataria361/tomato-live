import math
import random
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import create_access_token, hash_password
from app.db.models import Customer, Restaurant, Rider, User, UserRole
from app.schemas.eval import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)

# Pre-computed password hash placeholder for synthetic eval actors so creating 100+ actors
# in a single eval request stays fast (avoids running bcrypt 100+ times per test call).
_EVAL_PASSWORD_HASH: str | None = None


def _get_eval_password_hash() -> str:
    global _EVAL_PASSWORD_HASH
    if _EVAL_PASSWORD_HASH is None:
        _EVAL_PASSWORD_HASH = hash_password(f"eval-{uuid4().hex}")
    return _EVAL_PASSWORD_HASH


def _jitter_coords(lat: float, lng: float, max_radius_km: float = 1.0) -> tuple[float, float]:
    """Place a point uniformly within max_radius_km of (lat, lng)."""
    radius_km = max_radius_km * math.sqrt(random.random())
    bearing = random.uniform(0.0, 2.0 * math.pi)
    d_lat = (radius_km / 111.32) * math.cos(bearing)
    cos_lat = max(math.cos(math.radians(lat)), 1e-6)
    d_lng = (radius_km / (111.32 * cos_lat)) * math.sin(bearing)
    new_lat = max(-90.0, min(90.0, lat + d_lat))
    new_lng = max(-180.0, min(180.0, lng + d_lng))
    return round(new_lat, 6), round(new_lng, 6)


async def seed_eval_actors(db: AsyncSession, req: EvalActorsRequest) -> EvalActorsResponse:
    """Create riders, restaurants, and customers near the requested coordinates."""
    batch_tag = uuid4().hex[:8]
    password_hash = _get_eval_password_hash()

    riders_out: list[EvalRiderActor] = []
    restaurants_out: list[EvalSimpleActor] = []
    customers_out: list[EvalSimpleActor] = []

    for i in range(req.riders):
        actor_id = uuid4()
        lat, lng = _jitter_coords(req.near.lat, req.near.lng, max_radius_km=1.2)
        user = User(
            id=actor_id,
            email=f"rider-{batch_tag}-{i}@eval.example.com",
            password_hash=password_hash,
            name=f"Eval Rider {batch_tag}-{i}",
            role=UserRole.RIDER,
        )
        rider = Rider(
            id=actor_id,
            capacity=req.rider_capacity,
            active_orders=0,
            is_available=True,
            last_lat=lat,
            last_lng=lng,
        )
        db.add(user)
        db.add(rider)
        riders_out.append(
            EvalRiderActor(
                id=str(actor_id),
                token=create_access_token(actor_id, UserRole.RIDER.value),
                capacity=req.rider_capacity,
            )
        )

    for i in range(req.restaurants):
        actor_id = uuid4()
        lat, lng = _jitter_coords(req.near.lat, req.near.lng, max_radius_km=0.8)
        user = User(
            id=actor_id,
            email=f"restaurant-{batch_tag}-{i}@eval.example.com",
            password_hash=password_hash,
            name=f"Eval Restaurant {batch_tag}-{i}",
            role=UserRole.RESTAURANT,
        )
        restaurant = Restaurant(
            id=actor_id,
            name=f"Tomato Kitchen {batch_tag}-{i}",
            lat=lat,
            lng=lng,
            is_open=True,
        )
        db.add(user)
        db.add(restaurant)
        restaurants_out.append(
            EvalSimpleActor(
                id=str(actor_id),
                token=create_access_token(actor_id, UserRole.RESTAURANT.value),
            )
        )

    for i in range(req.customers):
        actor_id = uuid4()
        lat, lng = _jitter_coords(req.near.lat, req.near.lng, max_radius_km=1.5)
        user = User(
            id=actor_id,
            email=f"customer-{batch_tag}-{i}@eval.example.com",
            password_hash=password_hash,
            name=f"Eval Customer {batch_tag}-{i}",
            role=UserRole.CUSTOMER,
        )
        customer = Customer(
            id=actor_id,
            default_lat=lat,
            default_lng=lng,
        )
        db.add(user)
        db.add(customer)
        customers_out.append(
            EvalSimpleActor(
                id=str(actor_id),
                token=create_access_token(actor_id, UserRole.CUSTOMER.value),
            )
        )

    await db.commit()
    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
