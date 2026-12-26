import hashlib
import hmac
import json
import time
from datetime import UTC, datetime

from fastapi import status
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError, NotFoundError, UnauthorizedError
from app.db.models import Order, OrderEvent, OrderStatus, PaymentStatus, ProcessedWebhook
from app.db.redis_store import RealtimeStore
from app.schemas.payments import PaymentWebhookEvent, PaymentWebhookResponse


def parse_signature_header(header_value: str | None) -> tuple[int, str]:
    """Parse X-Signature header in format: t=<unix seconds>,v1=<hex hmac>."""
    if not header_value:
        raise UnauthorizedError(
            message="Missing X-Signature header", code="INVALID_WEBHOOK_SIGNATURE"
        )

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()

    raw_ts = parts.get("t")
    sig_v1 = parts.get("v1")
    if not raw_ts or not sig_v1:
        raise UnauthorizedError(
            message="Malformed X-Signature header; expected t=<unix>,v1=<hex>",
            code="INVALID_WEBHOOK_SIGNATURE",
        )
    try:
        timestamp = int(raw_ts)
    except ValueError as exc:
        raise UnauthorizedError(
            message="Invalid timestamp in X-Signature header",
            code="INVALID_WEBHOOK_SIGNATURE",
        ) from exc

    return timestamp, sig_v1.lower()


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    secret: str | None = None,
    tolerance_seconds: int | None = None,
    now_ts: float | None = None,
) -> int:
    settings = get_settings()
    webhook_secret = secret if secret is not None else settings.payment_webhook_secret
    tolerance = (
        tolerance_seconds
        if tolerance_seconds is not None
        else settings.payment_webhook_tolerance_seconds
    )
    current = now_ts if now_ts is not None else time.time()

    timestamp, provided_sig = parse_signature_header(signature_header)
    if abs(current - timestamp) > tolerance:
        raise UnauthorizedError(
            message="Webhook timestamp is outside the allowed replay window",
            code="WEBHOOK_TIMESTAMP_OUT_OF_RANGE",
        )

    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        webhook_secret.encode("utf-8"), signed_payload, hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(expected_sig, provided_sig):
        raise UnauthorizedError(
            message="Webhook signature verification failed",
            code="INVALID_WEBHOOK_SIGNATURE",
        )
    return timestamp


async def process_payment_webhook(
    db: AsyncSession,
    store: RealtimeStore,
    raw_body: bytes,
    signature_header: str | None,
) -> PaymentWebhookResponse:
    verify_webhook_signature(raw_body, signature_header)

    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
        event = PaymentWebhookEvent.model_validate(raw_json)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise AppError(
            code="INVALID_WEBHOOK_PAYLOAD",
            message="Invalid payment webhook JSON payload",
            status_code=status.HTTP_400_BAD_REQUEST,
        ) from exc

    # Fast idempotency check
    existing = await db.execute(
        select(ProcessedWebhook.event_id).where(ProcessedWebhook.event_id == event.id)
    )
    if existing.scalar_one_or_none() is not None:
        return PaymentWebhookResponse(
            status="duplicate",
            event_id=event.id,
            order_id=str(event.data.order_id),
        )

    order_res = await db.execute(
        select(Order).where(Order.id == event.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise NotFoundError(message="Order not found for webhook", code="ORDER_NOT_FOUND")

    now = datetime.now(UTC)
    webhook_record = ProcessedWebhook(
        event_id=event.id,
        event_type=event.type,
        order_id=order.id,
        payload=raw_json,
        processed_at=now,
    )
    db.add(webhook_record)

    status_changed = False
    previous_status = order.status.value

    if event.type == "payment.succeeded":
        order.payment_status = PaymentStatus.SUCCEEDED
        order.updated_at = now
        if order.status == OrderStatus.PLACED:
            order.status = OrderStatus.ACCEPTED
            order.accepted_at = now
            status_changed = True
            db.add(
                OrderEvent(
                    order_id=order.id,
                    event_type="payment_succeeded",
                    from_status=previous_status,
                    to_status=OrderStatus.ACCEPTED.value,
                    payload={
                        "webhook_id": event.id,
                        "amount": float(event.data.amount)
                        if event.data.amount is not None
                        else float(order.total),
                    },
                    created_at=now,
                )
            )
        else:
            db.add(
                OrderEvent(
                    order_id=order.id,
                    event_type="payment_succeeded_recorded",
                    from_status=previous_status,
                    to_status=order.status.value,
                    payload={"webhook_id": event.id},
                    created_at=now,
                )
            )
    elif event.type == "payment.failed":
        if order.payment_status != PaymentStatus.SUCCEEDED:
            order.payment_status = PaymentStatus.FAILED
            order.updated_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type="payment_failed",
                from_status=previous_status,
                to_status=order.status.value,
                payload={"webhook_id": event.id},
                created_at=now,
            )
        )
    else:
        db.add(
            OrderEvent(
                order_id=order.id,
                event_type=f"webhook:{event.type}",
                from_status=previous_status,
                to_status=order.status.value,
                payload={"webhook_id": event.id},
                created_at=now,
            )
        )

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        return PaymentWebhookResponse(
            status="duplicate",
            event_id=event.id,
            order_id=str(event.data.order_id),
        )

    if status_changed:
        await store.publish_order_event(
            str(order.id),
            {
                "event_type": "status",
                "order_id": str(order.id),
                "from_status": previous_status,
                "status": order.status.value,
                "payment_status": order.payment_status.value,
                "timestamp": now.isoformat(),
            },
        )

    return PaymentWebhookResponse(
        status="processed",
        event_id=event.id,
        order_id=str(order.id),
        order_status=order.status.value,
        details={"payment_status": order.payment_status.value, "type": event.type},
    )
