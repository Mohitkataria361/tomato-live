from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import get_current_user
from app.core.errors import ForbiddenError, NotFoundError
from app.db.models import Rider, User, UserRole
from app.db.redis_store import RealtimeStore, get_realtime_store
from app.db.session import get_db
from app.schemas.common import ErrorResponse
from app.schemas.riders import (
    OfferActionResponse,
    RiderLocationUpdateRequest,
    RiderLocationUpdateResponse,
    RiderOffersResponse,
)
from app.services.dispatch import (
    accept_offer,
    list_pending_offers_for_rider,
    reject_offer,
    update_rider_location,
)

router = APIRouter(
    prefix="/api/riders",
    tags=["Riders & Dispatch"],
    responses={
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        410: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)


def _authorize_rider_actor(rider_id: UUID, current_user: User) -> None:
    if current_user.role == UserRole.ADMIN:
        return
    if current_user.role != UserRole.RIDER or current_user.id != rider_id:
        raise ForbiddenError(message="You can only access your own rider resources")


@router.post("/{rider_id}/location", response_model=RiderLocationUpdateResponse)
async def post_rider_location(
    rider_id: UUID,
    payload: RiderLocationUpdateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> RiderLocationUpdateResponse:
    """Ingest a rider GPS ping into Redis GEO with a 60s offline TTL and broadcast live ETAs."""
    _authorize_rider_actor(rider_id, current_user)
    exists = (await db.execute(select(Rider.id).where(Rider.id == rider_id))).scalar_one_or_none()
    if exists is None:
        raise NotFoundError(message="Rider not found", code="RIDER_NOT_FOUND")
    return await update_rider_location(db=db, store=store, rider_id=rider_id, payload=payload)


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> RiderOffersResponse:
    """Return active pending dispatch offers for this rider."""
    _authorize_rider_actor(rider_id, current_user)
    return await list_pending_offers_for_rider(db=db, store=store, rider_id=rider_id)


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=OfferActionResponse)
async def accept_rider_offer(
    rider_id: UUID,
    offer_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> OfferActionResponse:
    """Atomically accept a dispatch offer within the 30s window."""
    _authorize_rider_actor(rider_id, current_user)
    return await accept_offer(db=db, store=store, rider_id=rider_id, offer_id=offer_id)


@router.post("/{rider_id}/offers/{offer_id}/reject", response_model=OfferActionResponse)
async def reject_rider_offer(
    rider_id: UUID,
    offer_id: UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    store: RealtimeStore = Depends(get_realtime_store),
) -> OfferActionResponse:
    """Reject a dispatch offer and immediately re-queue the order for the next rider."""
    _authorize_rider_actor(rider_id, current_user)
    return await reject_offer(db=db, store=store, rider_id=rider_id, offer_id=offer_id)
