from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class PaymentWebhookData(BaseModel):
    model_config = ConfigDict(extra="allow")

    order_id: UUID
    amount: Decimal | None = Field(default=None, ge=0)


class PaymentWebhookEvent(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str = Field(..., min_length=1, max_length=255)
    type: str = Field(..., min_length=1, max_length=100)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    status: str
    event_id: str
    order_id: str | None = None
    order_status: str | None = None
    details: dict[str, Any] | None = None
