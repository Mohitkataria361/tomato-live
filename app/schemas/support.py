from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field


class SupportAskRequest(BaseModel):
    order_id: UUID | None = None
    question: str = Field(..., min_length=1, max_length=2000)


class DelayClassificationResponse(BaseModel):
    order_id: UUID
    delay_reason: str
    status: str
    explanation: str
    signals: dict[str, Any] = Field(default_factory=dict)


class SupportAskResponse(BaseModel):
    order_id: UUID
    question: str
    answer: str
    status: str
    delay_reason: str
    eta_seconds: int | None = None
    tools_called: list[str]
    tool_outputs: dict[str, Any]
    provider: str
