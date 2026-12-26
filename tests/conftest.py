import hashlib
import hmac
import os
import time
from collections.abc import AsyncGenerator

import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

# Configure deterministic test environment before importing the app
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("JWT_SECRET", "test-jwt-secret-key-at-least-32-chars-long")
os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
os.environ.setdefault("RUN_DISPATCH_WORKER", "false")
os.environ.setdefault("RATE_LIMIT_ENABLED", "true")

from app.core.config import get_settings
from app.db.base import Base
from app.db.redis_store import (
    InMemoryRealtimeStore,
    get_realtime_store,
    set_realtime_store_override,
)
from app.db.session import get_db
from app.main import create_app


def sign_webhook_body(
    raw_body: bytes,
    secret: str = "whsec_aiopen_r2_test",
    timestamp: int | None = None,
) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    sig = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


@pytest_asyncio.fixture
async def realtime_store() -> AsyncGenerator[InMemoryRealtimeStore, None]:
    store = InMemoryRealtimeStore()
    set_realtime_store_override(store)
    yield store
    set_realtime_store_override(None)


@pytest_asyncio.fixture
async def test_session_factory(
    tmp_path,
) -> AsyncGenerator[async_sessionmaker[AsyncSession], None]:
    explicit_pg_url = os.environ.get("TEST_DATABASE_URL")
    if explicit_pg_url:
        if (
            explicit_pg_url.rstrip("/").endswith("/tomato")
            and os.environ.get("ALLOW_DROP_TEST_DB") != "true"
        ):
            raise RuntimeError(
                "Refusing to drop tables on the main 'tomato' database. "
                "Use a dedicated database (e.g. tomato_test) for TEST_DATABASE_URL."
            )
        engine = create_async_engine(explicit_pg_url, future=True)
    else:
        db_file = tmp_path / "tomato_test.db"
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{db_file.as_posix()}",
            future=True,
            connect_args={"timeout": 30},
        )
    async with engine.begin() as conn:
        if not explicit_pg_url:
            await conn.exec_driver_sql("PRAGMA journal_mode=WAL;")
            await conn.exec_driver_sql("PRAGMA busy_timeout=30000;")
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    yield factory

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture
async def client(
    test_session_factory: async_sessionmaker[AsyncSession],
    realtime_store: InMemoryRealtimeStore,
) -> AsyncGenerator[AsyncClient, None]:
    get_settings.cache_clear()
    app = create_app()

    async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
        async with test_session_factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_realtime_store] = lambda: realtime_store

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac

    app.dependency_overrides.clear()
    get_settings.cache_clear()
