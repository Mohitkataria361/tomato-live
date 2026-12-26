import json
import logging
import re
from typing import Any
from uuid import UUID

import httpx
from fastapi import status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import get_settings
from app.core.errors import AppError, NotFoundError
from app.db.models import Offer, OfferStatus, Order, OrderStatus, PaymentStatus, User
from app.db.redis_store import RealtimeStore
from app.schemas.support import DelayClassificationResponse, SupportAskResponse
from app.services.orders import _compute_order_eta, as_utc, ensure_order_access, utcnow

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)

SYSTEM_PROMPT = (
    "You are Tomato Live's order support assistant. "
    "RULES: NEVER guess, fabricate, or invent an order status, rider location, ETA, or delay reason. "
    "You MUST call the provided tools to read live order data before answering. "
    "Classify any delay strictly as one of: ON_TIME, PAYMENT_PENDING, RESTAURANT_PREP_DELAY, "
    "NO_RIDER_AVAILABLE, RIDER_TRAFFIC_DELAY, CANCELLED, or DELIVERED. "
    "Keep answers concise, empathetic, and strictly grounded in the tool outputs."
)

GEMINI_TOOL_DECLARATIONS: list[dict[str, Any]] = [
    {
        "function_declarations": [
            {
                "name": "get_order_status",
                "description": "Fetch the authoritative real-time status, payment status, total, rider ID, and lifecycle timestamps for an order.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "get_rider_eta",
                "description": "Fetch the assigned rider's live location, online state, distance in meters, and ETA in seconds.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "get_order_timeline",
                "description": "Fetch the chronological order event timeline and dispatch offer attempt counts.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
            {
                "name": "classify_delay",
                "description": "Classify why an order is delayed (or confirm ON_TIME) based on real order timestamps, offers, and rider telemetry.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"order_id": {"type": "STRING"}},
                    "required": ["order_id"],
                },
            },
        ]
    }
]


async def _load_authorized_order(db: AsyncSession, order_id: UUID, user: User) -> Order:
    res = await db.execute(
        select(Order)
        .options(selectinload(Order.events), selectinload(Order.offers))
        .where(Order.id == order_id)
    )
    order = res.scalar_one_or_none()
    if order is None:
        raise NotFoundError(message="Order not found", code="ORDER_NOT_FOUND")
    ensure_order_access(order, user)
    return order


async def tool_get_order_status(order: Order) -> dict[str, Any]:
    return {
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "total": round(float(order.total), 2),
        "rider_assigned": order.rider_id is not None,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "created_at": as_utc(order.created_at).isoformat() if order.created_at else None,
        "accepted_at": as_utc(order.accepted_at).isoformat() if order.accepted_at else None,
        "ready_at": as_utc(order.ready_at).isoformat() if order.ready_at else None,
        "picked_up_at": as_utc(order.picked_up_at).isoformat() if order.picked_up_at else None,
        "delivered_at": as_utc(order.delivered_at).isoformat() if order.delivered_at else None,
        "cancelled_at": as_utc(order.cancelled_at).isoformat() if order.cancelled_at else None,
    }


async def tool_get_rider_eta(order: Order, store: RealtimeStore) -> dict[str, Any]:
    if order.rider_id is None:
        return {
            "order_id": str(order.id),
            "rider_assigned": False,
            "rider_online": False,
            "eta_seconds": None,
            "distance_meters": None,
            "location": None,
        }

    rid_str = str(order.rider_id)
    loc = await store.get_rider_location(rid_str)
    online = await store.is_rider_online(rid_str)
    if loc is None:
        return {
            "order_id": str(order.id),
            "rider_assigned": True,
            "rider_id": rid_str,
            "rider_online": online,
            "eta_seconds": None,
            "distance_meters": None,
            "location": None,
        }

    eta_seconds, distance_meters = _compute_order_eta(order, loc["lat"], loc["lng"])
    return {
        "order_id": str(order.id),
        "rider_assigned": True,
        "rider_id": rid_str,
        "rider_online": online,
        "eta_seconds": eta_seconds,
        "distance_meters": distance_meters,
        "location": {"lat": loc["lat"], "lng": loc["lng"]},
    }


async def tool_get_order_timeline(order: Order) -> dict[str, Any]:
    offers_summary = {
        "total": len(order.offers),
        "pending": sum(1 for o in order.offers if o.status == OfferStatus.PENDING),
        "expired": sum(1 for o in order.offers if o.status == OfferStatus.EXPIRED),
        "rejected": sum(1 for o in order.offers if o.status == OfferStatus.REJECTED),
        "accepted": sum(1 for o in order.offers if o.status == OfferStatus.ACCEPTED),
    }
    events = [
        {
            "event_type": ev.event_type,
            "from_status": ev.from_status,
            "to_status": ev.to_status,
            "created_at": as_utc(ev.created_at).isoformat() if ev.created_at else None,
        }
        for ev in order.events
    ]
    return {"order_id": str(order.id), "events": events, "offers": offers_summary}


async def tool_classify_delay(order: Order, store: RealtimeStore) -> dict[str, Any]:
    now = utcnow()
    eta_info = await tool_get_rider_eta(order, store)
    eta_seconds = eta_info.get("eta_seconds")
    expired_offers = sum(1 for o in order.offers if o.status == OfferStatus.EXPIRED)
    rejected_offers = sum(1 for o in order.offers if o.status == OfferStatus.REJECTED)
    pending_offers = sum(1 for o in order.offers if o.status == OfferStatus.PENDING)

    def _mins_since(dt: Any) -> float:
        aware = as_utc(dt)
        if aware is None:
            return 0.0
        return round(max(0.0, (now - aware).total_seconds() / 60.0), 1)

    signals: dict[str, Any] = {
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "expired_offers": expired_offers,
        "rejected_offers": rejected_offers,
        "pending_offers": pending_offers,
        "eta_seconds": eta_seconds,
        "rider_online": eta_info.get("rider_online", False),
    }

    if order.status == OrderStatus.DELIVERED:
        reason = "DELIVERED"
        explanation = "This order has already been delivered."
    elif order.status == OrderStatus.CANCELLED:
        reason = "CANCELLED"
        explanation = "This order has been cancelled."
    elif order.status == OrderStatus.PLACED:
        mins = _mins_since(order.created_at)
        signals["minutes_waiting_payment"] = mins
        reason = "PAYMENT_PENDING"
        explanation = f"Waiting for payment confirmation ({mins} min elapsed since placement)."
    elif order.status == OrderStatus.ACCEPTED:
        mins = _mins_since(order.accepted_at or order.created_at)
        signals["minutes_in_prep"] = mins
        if mins >= 15:
            reason = "RESTAURANT_PREP_DELAY"
            explanation = f"The restaurant has been preparing the order for {mins} min."
        else:
            reason = "ON_TIME"
            explanation = f"The restaurant is preparing the order ({mins} min elapsed)."
    elif order.status == OrderStatus.READY:
        mins = _mins_since(order.ready_at or order.updated_at)
        signals["minutes_since_ready"] = mins
        if order.rider_id is None:
            if mins >= 2 or expired_offers > 0 or rejected_offers > 0:
                reason = "NO_RIDER_AVAILABLE"
                explanation = (
                    f"Order has been ready for {mins} min with no rider assigned yet "
                    f"(expired offers: {expired_offers}, rejected offers: {rejected_offers}, "
                    f"pending offers: {pending_offers})."
                )
            else:
                reason = "ON_TIME"
                explanation = "Order is ready and dispatch is actively matching a nearby rider."
        else:
            if (eta_seconds is not None and eta_seconds > 900) or (
                not eta_info.get("rider_online", False) and mins >= 5
            ):
                reason = "RIDER_TRAFFIC_DELAY"
                explanation = (
                    f"Rider is assigned and heading to pickup (ETA: {eta_seconds}s, "
                    f"online: {eta_info.get('rider_online')})."
                )
            else:
                reason = "ON_TIME"
                eta_text = f"{max(1, round(eta_seconds / 60))} min" if eta_seconds is not None else "unavailable"
                explanation = f"Rider is assigned and heading to the restaurant (ETA: {eta_text})."
    elif order.status == OrderStatus.PICKED_UP:
        mins = _mins_since(order.picked_up_at or order.updated_at)
        signals["minutes_in_transit"] = mins
        if (eta_seconds is not None and eta_seconds > 1200) or mins >= 25 or (
            not eta_info.get("rider_online", False) and mins >= 5
        ):
            reason = "RIDER_TRAFFIC_DELAY"
            explanation = (
                f"Order is in transit for {mins} min "
                f"(ETA: {eta_seconds}s, rider online: {eta_info.get('rider_online')})."
            )
        else:
            reason = "ON_TIME"
            eta_text = f"{max(1, round(eta_seconds / 60))} min" if eta_seconds is not None else "unavailable"
            explanation = f"Order is on the way with your rider (ETA: {eta_text})."
    else:
        reason = "ON_TIME"
        explanation = f"Order status is {order.status.value}."

    return {
        "order_id": str(order.id),
        "delay_reason": reason,
        "explanation": explanation,
        "signals": signals,
    }


def _build_deterministic_answer(
    status_data: dict[str, Any],
    eta_data: dict[str, Any],
    delay_data: dict[str, Any],
) -> str:
    order_status = status_data["status"]
    eta_seconds = eta_data.get("eta_seconds")
    delay_reason = delay_data["delay_reason"]
    explanation = delay_data["explanation"]

    parts = [f"Your order is currently **{order_status}** (payment: {status_data['payment_status']})."]
    if eta_seconds is not None and order_status in ("READY", "PICKED_UP"):
        mins = max(1, round(eta_seconds / 60)) if eta_seconds > 0 else 0
        dist = eta_data.get("distance_meters")
        dist_note = f", ~{dist / 1000:.1f} km away" if dist is not None else ""
        parts.append(f"Estimated rider ETA: **{mins} min** ({eta_seconds}s{dist_note}).")
    parts.append(f"Delay classification: **{delay_reason}** — {explanation}")
    return " ".join(parts)


async def _execute_tool(
    name: str, order: Order, store: RealtimeStore
) -> dict[str, Any]:
    if name == "get_order_status":
        return await tool_get_order_status(order)
    if name == "get_rider_eta":
        return await tool_get_rider_eta(order, store)
    if name == "get_order_timeline":
        return await tool_get_order_timeline(order)
    if name == "classify_delay":
        return await tool_classify_delay(order, store)
    return {"error": f"Unknown tool: {name}"}


async def _ask_gemini_with_tools(
    question: str,
    order: Order,
    store: RealtimeStore,
) -> tuple[str, list[str], dict[str, Any]] | None:
    """Run Gemini tool-calling loop. Returns None if API key unset or remote call fails."""
    settings = get_settings()
    if not settings.gemini_api_key:
        return None

    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{settings.gemini_model}:generateContent"
    )
    contents: list[dict[str, Any]] = [
        {
            "role": "user",
            "parts": [{"text": f"Order ID: {order.id}\nQuestion: {question}"}],
        }
    ]
    tools_called: list[str] = []
    tool_outputs: dict[str, Any] = {}

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            for _ in range(4):
                payload = {
                    "system_instruction": {"parts": [{"text": SYSTEM_PROMPT}]},
                    "contents": contents,
                    "tools": GEMINI_TOOL_DECLARATIONS,
                    "generationConfig": {"temperature": 0.1},
                }
                resp = await client.post(url, params={"key": settings.gemini_api_key}, json=payload)
                if resp.status_code != 200:
                    logger.warning("Gemini API returned %s: %s", resp.status_code, resp.text[:300])
                    return None
                data = resp.json()
                candidates = data.get("candidates") or []
                if not candidates:
                    return None

                model_content = candidates[0].get("content") or {}
                parts = model_content.get("parts") or []
                fn_calls = [p["functionCall"] for p in parts if "functionCall" in p]

                if not fn_calls:
                    text_parts = [p["text"] for p in parts if "text" in p]
                    final_text = "\n".join(text_parts).strip()
                    if not final_text or not tools_called:
                        # Enforce grounding: require at least one tool call
                        return None
                    return final_text, tools_called, tool_outputs

                contents.append(model_content)
                fn_response_parts: list[dict[str, Any]] = []
                for call in fn_calls:
                    tool_name = call.get("name", "")
                    result = await _execute_tool(tool_name, order, store)
                    tools_called.append(tool_name)
                    tool_outputs[tool_name] = result
                    fn_response_parts.append(
                        {
                            "functionResponse": {
                                "name": tool_name,
                                "response": {"result": result},
                            }
                        }
                    )
                contents.append({"role": "user", "parts": fn_response_parts})
    except Exception as exc:
        logger.warning("Gemini tool-calling failed, falling back deterministically: %s", exc)
        return None
    return None


def resolve_order_id(explicit_order_id: UUID | None, question: str) -> UUID:
    if explicit_order_id is not None:
        return explicit_order_id
    match = _UUID_RE.search(question)
    if match:
        return UUID(match.group(0))
    raise AppError(
        code="ORDER_ID_REQUIRED",
        message="Please provide order_id (or include the order UUID in your question)",
        status_code=status.HTTP_400_BAD_REQUEST,
    )


async def classify_order_delay(
    db: AsyncSession, store: RealtimeStore, order_id: UUID, current_user: User
) -> DelayClassificationResponse:
    order = await _load_authorized_order(db, order_id, current_user)
    delay = await tool_classify_delay(order, store)
    if order.delay_reason != delay["delay_reason"]:
        order.delay_reason = delay["delay_reason"]
        await db.commit()
    return DelayClassificationResponse(
        order_id=order.id,
        delay_reason=delay["delay_reason"],
        status=order.status.value,
        explanation=delay["explanation"],
        signals=delay["signals"],
    )


async def ask_support(
    db: AsyncSession,
    store: RealtimeStore,
    current_user: User,
    order_id: UUID | None,
    question: str,
) -> SupportAskResponse:
    target_order_id = resolve_order_id(order_id, question)
    order = await _load_authorized_order(db, target_order_id, current_user)

    gemini_result = await _ask_gemini_with_tools(question, order, store)

    # Always ensure authoritative status, ETA, and delay classification are grounded and saved.
    status_data = await tool_get_order_status(order)
    eta_data = await tool_get_rider_eta(order, store)
    timeline_data = await tool_get_order_timeline(order)
    delay_data = await tool_classify_delay(order, store)

    if order.delay_reason != delay_data["delay_reason"]:
        order.delay_reason = delay_data["delay_reason"]
        await db.commit()

    if gemini_result is not None:
        answer, tools_called, tool_outputs = gemini_result
        tool_outputs.setdefault("get_order_status", status_data)
        tool_outputs.setdefault("get_rider_eta", eta_data)
        tool_outputs.setdefault("classify_delay", delay_data)
        provider = "gemini"
    else:
        answer = _build_deterministic_answer(status_data, eta_data, delay_data)
        tools_called = [
            "get_order_status",
            "get_rider_eta",
            "get_order_timeline",
            "classify_delay",
        ]
        tool_outputs = {
            "get_order_status": status_data,
            "get_rider_eta": eta_data,
            "get_order_timeline": timeline_data,
            "classify_delay": delay_data,
        }
        provider = "deterministic_fallback"

    return SupportAskResponse(
        order_id=order.id,
        question=question,
        answer=answer,
        status=status_data["status"],
        delay_reason=delay_data["delay_reason"],
        eta_seconds=eta_data.get("eta_seconds"),
        tools_called=tools_called,
        tool_outputs=tool_outputs,
        provider=provider,
    )
