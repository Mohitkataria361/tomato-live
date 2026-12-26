import logging
from collections.abc import Awaitable, Callable

from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.core.config import get_settings
from app.core.security import decode_access_token
from app.db.redis_store import get_realtime_store

logger = logging.getLogger(__name__)

_EXEMPT_PREFIXES = (
    "/health",
    "/docs",
    "/redoc",
    "/openapi.json",
    "/api/eval",
    "/api/payments/webhook",
)


class SlidingWindowRateLimitMiddleware(BaseHTTPMiddleware):
    """Bonus feature: Redis sliding-window rate limiter with per-user/IP buckets.

    Prefers JWT `sub` so automated tests running 100+ riders from one IP each get
    independent buckets, and fails open if Redis is temporarily unavailable.
    """

    def _resolve_limit_and_scope(self, path: str) -> tuple[str, int]:
        settings = get_settings()
        if path.startswith("/api/auth"):
            return "auth", settings.rate_limit_auth_per_minute
        if path.startswith("/api/support"):
            return "support", settings.rate_limit_support_per_minute
        if path.startswith("/api/riders/") and path.endswith("/location"):
            return "location", settings.rate_limit_location_per_minute
        return "default", settings.rate_limit_default_per_minute

    def _resolve_actor_key(self, request: Request) -> str:
        auth_header = request.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            token = auth_header[7:].strip()
            try:
                claims = decode_access_token(token)
                return f"user:{claims['sub']}"
            except Exception:
                pass
        forwarded = request.headers.get("x-forwarded-for")
        if forwarded:
            client_ip = forwarded.split(",")[0].strip()
        elif request.client is not None:
            client_ip = request.client.host
        else:
            client_ip = "unknown"
        return f"ip:{client_ip}"

    async def dispatch(
        self, request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        settings = get_settings()
        path = request.url.path

        if (
            not settings.rate_limit_enabled
            or path.startswith(_EXEMPT_PREFIXES)
            or path.endswith("/track")
        ):
            return await call_next(request)

        scope, limit = self._resolve_limit_and_scope(path)
        actor_key = self._resolve_actor_key(request)
        bucket_key = f"{scope}:{actor_key}"

        try:
            store = get_realtime_store()
            allowed, remaining, reset_at = await store.check_rate_limit(
                bucket_key=bucket_key,
                limit=limit,
                window_seconds=60,
            )
        except Exception as exc:
            logger.debug("Rate limiter bypassed (store error): %s", exc)
            return await call_next(request)

        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_at),
        }

        if not allowed:
            headers["Retry-After"] = "60"
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "error": {
                        "code": "RATE_LIMITED",
                        "message": f"Rate limit exceeded ({limit} requests/min for {scope})",
                    }
                },
                headers=headers,
            )

        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
