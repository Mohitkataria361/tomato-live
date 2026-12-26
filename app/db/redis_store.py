import asyncio
import json
import time
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Protocol

from redis.asyncio import Redis

from app.core.geo import haversine_km
from app.db.redis import get_redis

GEO_KEY = "riders:geo"
HEARTBEAT_KEY = "riders:heartbeat"
DISPATCH_QUEUE_KEY = "dispatch:queue"
OFFERS_EXPIRY_KEY = "offers:expiry"


def _last_seen_key(rider_id: str) -> str:
    return f"rider:last_seen:{rider_id}"


def _loc_key(rider_id: str) -> str:
    return f"rider:loc:{rider_id}"


def _rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def _order_channel(order_id: str) -> str:
    return f"order:{order_id}"


def _rider_channel(rider_id: str) -> str:
    return f"rider:{rider_id}"


class RealtimeStore(Protocol):
    async def set_rider_location(
        self, rider_id: str, lat: float, lng: float, ttl_seconds: int, now_ts: float | None = None
    ) -> None: ...

    async def get_rider_location(self, rider_id: str) -> dict[str, Any] | None: ...

    async def is_rider_online(self, rider_id: str, now_ts: float | None = None) -> bool: ...

    async def find_nearby_online_riders(
        self, lat: float, lng: float, radius_km: float, limit: int = 50, now_ts: float | None = None
    ) -> list[tuple[str, float]]: ...

    async def prune_offline_riders(
        self, offline_ttl_seconds: int, now_ts: float | None = None
    ) -> int: ...

    async def enqueue_dispatch(self, order_id: str) -> None: ...

    async def dequeue_dispatch(self, timeout_seconds: float = 0.25) -> str | None: ...

    async def dispatch_queue_length(self) -> int: ...

    async def schedule_offer_expiry(self, offer_id: str, expires_at_ts: float) -> None: ...

    async def remove_offer_expiry(self, offer_id: str) -> None: ...

    async def get_expired_offers(self, now_ts: float | None = None) -> list[str]: ...

    async def add_rider_active_order(self, rider_id: str, order_id: str) -> None: ...

    async def remove_rider_active_order(self, rider_id: str, order_id: str) -> None: ...

    async def get_rider_active_orders(self, rider_id: str) -> set[str]: ...

    async def publish_order_event(self, order_id: str, payload: dict[str, Any]) -> None: ...

    async def publish_rider_event(self, rider_id: str, payload: dict[str, Any]) -> None: ...

    @asynccontextmanager
    async def subscribe_order_events(
        self, order_id: str
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        yield _empty_iter()  # pragma: no cover

    async def check_rate_limit(
        self, bucket_key: str, limit: int, window_seconds: int = 60, now_ts: float | None = None
    ) -> tuple[bool, int, int]: ...


async def _empty_iter() -> AsyncIterator[dict[str, Any]]:
    if False:  # pragma: no cover
        yield {}


class RedisRealtimeStore:
    """Production Redis implementation using GEO, TTL heartbeats, Lists, ZSETs, and Pub/Sub."""

    def __init__(self, redis_client: Redis) -> None:
        self.redis = redis_client

    async def set_rider_location(
        self, rider_id: str, lat: float, lng: float, ttl_seconds: int, now_ts: float | None = None
    ) -> None:
        ts = now_ts if now_ts is not None else time.time()
        payload = {"lat": str(lat), "lng": str(lng), "updated_at": str(ts)}
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
            pipe.set(_last_seen_key(rider_id), str(ts), ex=ttl_seconds)
            pipe.zadd(HEARTBEAT_KEY, {rider_id: ts})
            pipe.hset(_loc_key(rider_id), mapping=payload)
            pipe.expire(_loc_key(rider_id), max(ttl_seconds * 2, 120))
            await pipe.execute()

    async def get_rider_location(self, rider_id: str) -> dict[str, Any] | None:
        raw = await self.redis.hgetall(_loc_key(rider_id))
        if not raw:
            return None
        return {
            "lat": float(raw["lat"]),
            "lng": float(raw["lng"]),
            "updated_at": float(raw["updated_at"]),
        }

    async def is_rider_online(self, rider_id: str, now_ts: float | None = None) -> bool:
        return bool(await self.redis.exists(_last_seen_key(rider_id)))

    async def find_nearby_online_riders(
        self, lat: float, lng: float, radius_km: float, limit: int = 50, now_ts: float | None = None
    ) -> list[tuple[str, float]]:
        results = await self.redis.geosearch(
            GEO_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=limit,
            withdist=True,
        )
        if not results:
            return []

        rider_ids = [str(item[0]) for item in results]
        async with self.redis.pipeline(transaction=False) as pipe:
            for rid in rider_ids:
                pipe.exists(_last_seen_key(rid))
            online_flags = await pipe.execute()

        nearby: list[tuple[str, float]] = []
        for (rid, dist), is_online in zip(results, online_flags, strict=False):
            if is_online:
                nearby.append((str(rid), float(dist)))
        return nearby

    async def prune_offline_riders(
        self, offline_ttl_seconds: int, now_ts: float | None = None
    ) -> int:
        ts = now_ts if now_ts is not None else time.time()
        cutoff = ts - offline_ttl_seconds
        stale_ids = await self.redis.zrangebyscore(HEARTBEAT_KEY, min="-inf", max=cutoff)
        if not stale_ids:
            return 0
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.zrem(GEO_KEY, *stale_ids)
            pipe.zrem(HEARTBEAT_KEY, *stale_ids)
            await pipe.execute()
        return len(stale_ids)

    async def enqueue_dispatch(self, order_id: str) -> None:
        await self.redis.lpush(DISPATCH_QUEUE_KEY, order_id)

    async def dequeue_dispatch(self, timeout_seconds: float = 0.25) -> str | None:
        if timeout_seconds >= 1:
            result = await self.redis.brpop(DISPATCH_QUEUE_KEY, timeout=int(timeout_seconds))
            return str(result[1]) if result else None
        item = await self.redis.rpop(DISPATCH_QUEUE_KEY)
        if item is not None:
            return str(item)
        await asyncio.sleep(max(timeout_seconds, 0.05))
        return None

    async def dispatch_queue_length(self) -> int:
        return int(await self.redis.llen(DISPATCH_QUEUE_KEY))

    async def schedule_offer_expiry(self, offer_id: str, expires_at_ts: float) -> None:
        await self.redis.zadd(OFFERS_EXPIRY_KEY, {offer_id: expires_at_ts})

    async def remove_offer_expiry(self, offer_id: str) -> None:
        await self.redis.zrem(OFFERS_EXPIRY_KEY, offer_id)

    async def get_expired_offers(self, now_ts: float | None = None) -> list[str]:
        ts = now_ts if now_ts is not None else time.time()
        items = await self.redis.zrangebyscore(OFFERS_EXPIRY_KEY, min="-inf", max=ts)
        return [str(item) for item in items]

    async def add_rider_active_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.sadd(_rider_active_orders_key(rider_id), order_id)

    async def remove_rider_active_order(self, rider_id: str, order_id: str) -> None:
        await self.redis.srem(_rider_active_orders_key(rider_id), order_id)

    async def get_rider_active_orders(self, rider_id: str) -> set[str]:
        members = await self.redis.smembers(_rider_active_orders_key(rider_id))
        return {str(m) for m in members}

    async def publish_order_event(self, order_id: str, payload: dict[str, Any]) -> None:
        await self.redis.publish(_order_channel(order_id), json.dumps(payload, default=str))

    async def publish_rider_event(self, rider_id: str, payload: dict[str, Any]) -> None:
        await self.redis.publish(_rider_channel(rider_id), json.dumps(payload, default=str))

    @asynccontextmanager
    async def subscribe_order_events(
        self, order_id: str
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        pubsub = self.redis.pubsub()
        channel = _order_channel(order_id)
        await pubsub.subscribe(channel)

        async def _iter_messages() -> AsyncIterator[dict[str, Any]]:
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    raw = msg.get("data")
                    if isinstance(raw, str):
                        try:
                            yield json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                else:
                    await asyncio.sleep(0.05)

        try:
            yield _iter_messages()
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    async def check_rate_limit(
        self, bucket_key: str, limit: int, window_seconds: int = 60, now_ts: float | None = None
    ) -> tuple[bool, int, int]:
        ts = now_ts if now_ts is not None else time.time()
        window_start = ts - window_seconds
        member = f"{ts}:{time.monotonic_ns()}"
        key = f"rl:{bucket_key}"
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.zremrangebyscore(key, 0, window_start)
            pipe.zcard(key)
            pipe.zadd(key, {member: ts})
            pipe.expire(key, window_seconds + 5)
            results = await pipe.execute()

        current_count = int(results[1])
        reset_at = int(ts + window_seconds)
        if current_count >= limit:
            await self.redis.zrem(key, member)
            return False, 0, reset_at
        return True, max(0, limit - current_count - 1), reset_at


class InMemoryRealtimeStore:
    """In-memory implementation matching RedisRealtimeStore semantics for unit tests."""

    def __init__(self) -> None:
        self.locations: dict[str, dict[str, Any]] = {}
        self.last_seen_expires: dict[str, float] = {}
        self.heartbeats: dict[str, float] = {}
        self.dispatch_queue: asyncio.Queue[str] = asyncio.Queue()
        self.offer_expiries: dict[str, float] = {}
        self.rider_active_orders: dict[str, set[str]] = defaultdict(set)
        self.order_subscribers: dict[str, list[asyncio.Queue[dict[str, Any]]]] = defaultdict(list)
        self.rider_events: list[tuple[str, dict[str, Any]]] = []
        self.rate_buckets: dict[str, list[float]] = defaultdict(list)

    async def set_rider_location(
        self, rider_id: str, lat: float, lng: float, ttl_seconds: int, now_ts: float | None = None
    ) -> None:
        ts = now_ts if now_ts is not None else time.time()
        self.locations[rider_id] = {"lat": lat, "lng": lng, "updated_at": ts}
        self.last_seen_expires[rider_id] = ts + ttl_seconds
        self.heartbeats[rider_id] = ts

    async def get_rider_location(self, rider_id: str) -> dict[str, Any] | None:
        return self.locations.get(rider_id)

    async def is_rider_online(self, rider_id: str, now_ts: float | None = None) -> bool:
        ts = now_ts if now_ts is not None else time.time()
        exp = self.last_seen_expires.get(rider_id)
        return exp is not None and exp > ts

    async def find_nearby_online_riders(
        self, lat: float, lng: float, radius_km: float, limit: int = 50, now_ts: float | None = None
    ) -> list[tuple[str, float]]:
        ts = now_ts if now_ts is not None else time.time()
        candidates: list[tuple[str, float]] = []
        for rider_id, loc in self.locations.items():
            exp = self.last_seen_expires.get(rider_id)
            if exp is None or exp <= ts:
                continue
            dist = haversine_km(lat, lng, loc["lat"], loc["lng"])
            if dist <= radius_km:
                candidates.append((rider_id, dist))
        candidates.sort(key=lambda item: item[1])
        return candidates[:limit]

    async def prune_offline_riders(
        self, offline_ttl_seconds: int, now_ts: float | None = None
    ) -> int:
        ts = now_ts if now_ts is not None else time.time()
        cutoff = ts - offline_ttl_seconds
        stale = [rid for rid, hb in self.heartbeats.items() if hb <= cutoff]
        for rid in stale:
            self.heartbeats.pop(rid, None)
            self.last_seen_expires.pop(rid, None)
        return len(stale)

    async def enqueue_dispatch(self, order_id: str) -> None:
        await self.dispatch_queue.put(order_id)

    async def dequeue_dispatch(self, timeout_seconds: float = 0.25) -> str | None:
        try:
            return await asyncio.wait_for(self.dispatch_queue.get(), timeout=timeout_seconds)
        except TimeoutError:
            return None

    async def dispatch_queue_length(self) -> int:
        return self.dispatch_queue.qsize()

    async def schedule_offer_expiry(self, offer_id: str, expires_at_ts: float) -> None:
        self.offer_expiries[offer_id] = expires_at_ts

    async def remove_offer_expiry(self, offer_id: str) -> None:
        self.offer_expiries.pop(offer_id, None)

    async def get_expired_offers(self, now_ts: float | None = None) -> list[str]:
        ts = now_ts if now_ts is not None else time.time()
        return [oid for oid, exp in self.offer_expiries.items() if exp <= ts]

    async def add_rider_active_order(self, rider_id: str, order_id: str) -> None:
        self.rider_active_orders[rider_id].add(order_id)

    async def remove_rider_active_order(self, rider_id: str, order_id: str) -> None:
        self.rider_active_orders[rider_id].discard(order_id)

    async def get_rider_active_orders(self, rider_id: str) -> set[str]:
        return set(self.rider_active_orders.get(rider_id, set()))

    async def publish_order_event(self, order_id: str, payload: dict[str, Any]) -> None:
        for queue in list(self.order_subscribers.get(order_id, [])):
            await queue.put(payload)

    async def publish_rider_event(self, rider_id: str, payload: dict[str, Any]) -> None:
        self.rider_events.append((rider_id, payload))

    @asynccontextmanager
    async def subscribe_order_events(
        self, order_id: str
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.order_subscribers[order_id].append(queue)

        async def _iter_messages() -> AsyncIterator[dict[str, Any]]:
            while True:
                yield await queue.get()

        try:
            yield _iter_messages()
        finally:
            subs = self.order_subscribers.get(order_id, [])
            if queue in subs:
                subs.remove(queue)

    async def check_rate_limit(
        self, bucket_key: str, limit: int, window_seconds: int = 60, now_ts: float | None = None
    ) -> tuple[bool, int, int]:
        ts = now_ts if now_ts is not None else time.time()
        cutoff = ts - window_seconds
        timestamps = [t for t in self.rate_buckets[bucket_key] if t > cutoff]
        reset_at = int(ts + window_seconds)
        if len(timestamps) >= limit:
            self.rate_buckets[bucket_key] = timestamps
            return False, 0, reset_at
        timestamps.append(ts)
        self.rate_buckets[bucket_key] = timestamps
        return True, max(0, limit - len(timestamps)), reset_at


_store_override: RealtimeStore | None = None


def set_realtime_store_override(store: RealtimeStore | None) -> None:
    global _store_override
    _store_override = store


def get_realtime_store() -> RealtimeStore:
    if _store_override is not None:
        return _store_override
    return RedisRealtimeStore(get_redis())
