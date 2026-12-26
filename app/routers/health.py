from fastapi import APIRouter, Response, status

from app.core.config import get_settings
from app.db.redis import check_redis_health
from app.db.session import check_db_health
from app.schemas.common import HealthResponse, ReadinessResponse

router = APIRouter(tags=["Health"])


@router.get("/health", response_model=HealthResponse)
async def liveness() -> HealthResponse:
    settings = get_settings()
    return HealthResponse(
        status="ok",
        service=settings.app_name,
        version=settings.app_version,
        environment=settings.environment,
    )


@router.head("/health", status_code=status.HTTP_200_OK, include_in_schema=False)
async def liveness_head() -> Response:
    return Response(status_code=status.HTTP_200_OK)


@router.get("/health/ready", response_model=ReadinessResponse)
async def readiness(response: Response) -> ReadinessResponse:
    db_ok = await check_db_health()
    redis_ok = await check_redis_health()
    all_ok = db_ok and redis_ok
    if not all_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return ReadinessResponse(
        status="ready" if all_ok else "degraded",
        checks={"database": db_ok, "redis": redis_ok},
    )


@router.head("/health/ready", status_code=status.HTTP_200_OK, include_in_schema=False)
async def readiness_head() -> Response:
    db_ok = await check_db_health()
    redis_ok = await check_redis_health()
    code = status.HTTP_200_OK if (db_ok and redis_ok) else status.HTTP_503_SERVICE_UNAVAILABLE
    return Response(status_code=code)
