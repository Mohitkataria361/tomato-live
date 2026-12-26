from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import get_current_user
from app.db.models import User
from app.db.redis_store import RealtimeStore, get_realtime_store
from app.db.session import get_db
from app.schemas.common import ErrorResponse
from app.schemas.support import (
    DelayClassificationResponse,
    SupportAskRequest,
    SupportAskResponse,
)
from app.services.support import ask_support, classify_order_delay

router = APIRouter(
    prefix="/api/support",
    tags=["AI Support"],
    responses={
        400: {"model": ErrorResponse},
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
    },
)


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    payload: SupportAskRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> SupportAskResponse:
    """Answer order status and delay questions strictly from live DB/Redis tool calls."""
    return await ask_support(
        db=db,
        store=store,
        current_user=current_user,
        order_id=payload.order_id,
        question=payload.question,
    )


@router.get("/orders/{order_id}/delay", response_model=DelayClassificationResponse)
async def get_order_delay_classification(
    order_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> DelayClassificationResponse:
    """Return the live delay classification and underlying telemetry signals for ops."""
    return await classify_order_delay(
        db=db,
        store=store,
        order_id=order_id,
        current_user=current_user,
    )
