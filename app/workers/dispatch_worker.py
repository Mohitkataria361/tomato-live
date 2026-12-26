import asyncio
import logging
import time
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.models import Offer, OfferStatus, Order, OrderStatus
from app.db.redis_store import RealtimeStore, get_realtime_store
from app.db.session import get_session_factory
from app.services.dispatch import (
    as_utc,
    create_dispatch_offer_for_order,
    expire_offer_if_needed,
    utcnow,
)

logger = logging.getLogger(__name__)


class DispatchWorker:
    """Async background worker handling queue dispatch, 30s offer expiry, and 60s offline pruning."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        store: RealtimeStore | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._store = store
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._retry_schedule: dict[str, float] = {}

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        return self._session_factory or get_session_factory()

    @property
    def store(self) -> RealtimeStore:
        return self._store or get_realtime_store()

    def start(self) -> None:
        if self._tasks:
            return
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._dispatch_loop(), name="tomato-dispatch-loop"),
            asyncio.create_task(self._expiry_loop(), name="tomato-expiry-loop"),
            asyncio.create_task(self._heartbeat_sweep_loop(), name="tomato-heartbeat-sweep"),
        ]
        logger.info("Dispatch worker started (3 background loops)")

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Dispatch worker stopped")

    async def process_one_order(self, order_id_str: str) -> bool:
        """Process a single order_id from the dispatch queue. Returns True if an offer was made."""
        try:
            order_id = UUID(order_id_str)
        except ValueError:
            logger.warning("Ignoring invalid order_id in dispatch queue: %s", order_id_str)
            return False

        settings = get_settings()
        async with self.session_factory() as session:
            offer = await create_dispatch_offer_for_order(session, self.store, order_id)
            if offer is not None:
                self._retry_schedule.pop(order_id_str, None)
                return True

            # Only schedule retry if order is still READY and unassigned
            res = await session.execute(
                select(Order.status, Order.rider_id).where(Order.id == order_id)
            )
            row = res.first()
            if row is not None and row[0] == OrderStatus.READY and row[1] is None:
                self._retry_schedule[order_id_str] = (
                    time.time() + settings.dispatch_no_rider_retry_seconds
                )
            else:
                self._retry_schedule.pop(order_id_str, None)
            return False

    async def process_expired_offers_once(self) -> int:
        """Expire all offers past their deadline (from Redis ZSET + DB safety sweep)."""
        expired_count = 0
        expired_ids = set(await self.store.get_expired_offers())

        # DB safety sweep handles restarts or missed Redis ZSET entries
        now = utcnow()
        async with self.session_factory() as session:
            res = await session.execute(
                select(Offer.id).where(Offer.status == OfferStatus.PENDING)
            )
            pending_ids = res.scalars().all()
            if pending_ids:
                exp_res = await session.execute(
                    select(Offer.id, Offer.expires_at).where(
                        Offer.id.in_(pending_ids),
                        Offer.status == OfferStatus.PENDING,
                    )
                )
                for oid, exp_at in exp_res.all():
                    exp_utc = as_utc(exp_at)
                    if exp_utc is not None and exp_utc <= now:
                        expired_ids.add(str(oid))

        for oid_str in expired_ids:
            try:
                oid = UUID(oid_str)
            except ValueError:
                await self.store.remove_offer_expiry(oid_str)
                continue
            async with self.session_factory() as session:
                if await expire_offer_if_needed(session, self.store, oid, now=now):
                    expired_count += 1
        return expired_count

    async def _flush_retries(self) -> None:
        now = time.time()
        due = [oid for oid, retry_at in self._retry_schedule.items() if retry_at <= now]
        for oid in due:
            self._retry_schedule.pop(oid, None)
            await self.store.enqueue_dispatch(oid)

    async def _dispatch_loop(self) -> None:
        settings = get_settings()
        while not self._stop_event.is_set():
            try:
                await self._flush_retries()
                order_id_str = await self.store.dequeue_dispatch(
                    timeout_seconds=settings.dispatch_poll_interval_seconds
                )
                if order_id_str is None:
                    continue
                await self.process_one_order(order_id_str)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Error in dispatch loop: %s", exc)
                await asyncio.sleep(1.0)

    async def _expiry_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.process_expired_offers_once()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Error in offer expiry loop: %s", exc)
            await asyncio.sleep(1.0)

    async def _heartbeat_sweep_loop(self) -> None:
        settings = get_settings()
        while not self._stop_event.is_set():
            try:
                pruned = await self.store.prune_offline_riders(
                    settings.rider_offline_ttl_seconds
                )
                if pruned:
                    logger.info("Pruned %d offline rider(s) from GEO index", pruned)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Error in heartbeat sweep loop: %s", exc)
            await asyncio.sleep(15.0)


async def run_standalone_worker() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    worker = DispatchWorker()
    worker.start()
    try:
        while True:
            await asyncio.sleep(3600)
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(run_standalone_worker())
