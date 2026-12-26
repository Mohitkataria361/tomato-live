from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class RiderLocationUpdateRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_mps: float | None = Field(default=None, ge=0.0)


class RiderLocationUpdateResponse(BaseModel):
    rider_id: UUID
    lat: float
    lng: float
    online: bool
    ttl_seconds: int
    active_orders_notified: int


class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str
    expires_at: datetime | None = None


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class OfferActionResponse(BaseModel):
    offer_id: UUID
    order_id: UUID
    rider_id: UUID
    status: str
    order_status: str | None = None
    active_orders: int | None = None
    capacity: int | None = None
