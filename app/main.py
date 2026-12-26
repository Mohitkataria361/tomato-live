import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.core.config import get_settings
from app.core.errors import register_exception_handlers
from app.db.redis import close_redis
from app.db.session import dispose_engine
from app.middleware.rate_limit import SlidingWindowRateLimitMiddleware
from app.routers import auth, eval as eval_router, health, orders, payments, riders, support
from app.workers.dispatch_worker import DispatchWorker


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    _configure_logging(settings.log_level)
    logging.getLogger(__name__).info(
        "Starting %s v%s (env=%s, eval_hooks=%s, worker=%s, rate_limit=%s)",
        settings.app_name,
        settings.app_version,
        settings.environment,
        settings.enable_eval_hooks,
        settings.run_dispatch_worker,
        settings.rate_limit_enabled,
    )
    worker: DispatchWorker | None = None
    if settings.run_dispatch_worker:
        worker = DispatchWorker()
        app.state.dispatch_worker = worker
        worker.start()
    yield
    if worker is not None:
        await worker.stop()
    await close_redis()
    await dispose_engine()


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Order dispatch and live tracking backend for Tomato Live. "
            "Built with FastAPI, PostgreSQL (asyncpg), and Redis (GEO, Queue, Pub/Sub, Rate Limit)."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(SlidingWindowRateLimitMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_exception_handlers(app)

    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(eval_router.router)

    return app


app = create_app()
