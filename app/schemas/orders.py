from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_serializer

from app.db.models import OrderStatus, PaymentStatus
from app.schemas.common import GeoPoint


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: str | None = None
    price: float | None = Field(default=None, ge=0)
    quantity: int | None = Field(default=None, ge=1)
    qty: int | None = Field(default=None, ge=1)


class CreateOrderRequest(BaseModel):
    restaurant_id: UUID
    customer_id: UUID | None = None  # Only honored for admin callers
    items: list[dict[str, Any]] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0)
    dropoff: GeoPoint | None = None
    dropoff_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    dropoff_lng: float | None = Field(default=None, ge=-180.0, le=180.0)


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


class OrderEventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_type: str
    from_status: str | None = None
    to_status: str | None = None
    actor_id: UUID | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class RiderLocationSnapshot(BaseModel):
    lat: float
    lng: float
    online: bool
    updated_at: float | None = None


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    customer_id: UUID
    restaurant_id: UUID
    rider_id: UUID | None = None
    status: OrderStatus
    payment_status: PaymentStatus
    items: list[dict[str, Any]] = Field(default_factory=list)
    total: Decimal
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    delay_reason: str | None = None
    eta_seconds: int | None = None
    distance_meters: int | None = None
    rider_location: RiderLocationSnapshot | None = None
    created_at: datetime
    updated_at: datetime
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    events: list[OrderEventResponse] = Field(default_factory=list)

    @field_serializer("total")
    def serialize_total(self, value: Decimal) -> float:
        return round(float(value), 2)
