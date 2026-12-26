from fastapi import APIRouter, Depends, Header, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.redis_store import RealtimeStore, get_realtime_store
from app.db.session import get_db
from app.schemas.common import ErrorResponse
from app.schemas.payments import PaymentWebhookResponse
from app.services.payments import process_payment_webhook

router = APIRouter(
    prefix="/api/payments",
    tags=["Payments"],
    responses={
        400: {"model": ErrorResponse},
        401: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
    },
)


@router.post("/webhook", response_model=PaymentWebhookResponse)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> PaymentWebhookResponse:
    """Verify HMAC-SHA256 signed payment webhook and idempotently process order acceptance."""
    raw_body = await request.body()
    return await process_payment_webhook(
        db=db,
        store=store,
        raw_body=raw_body,
        signature_header=x_signature,
    )
