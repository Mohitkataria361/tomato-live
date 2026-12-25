from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import NotFoundError
from app.db.session import get_db
from app.schemas.common import ErrorResponse
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
from app.services.actors import seed_eval_actors

router = APIRouter(
    prefix="/api/eval",
    tags=["Evaluation Hooks"],
    responses={
        404: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    """Seed riders, restaurants, and customers near a coordinate for automated tests.

    Enabled only when ENABLE_EVAL_HOOKS=true.
    """
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise NotFoundError(
            message="Evaluation hooks are disabled",
            code="EVAL_HOOKS_DISABLED",
        )
    return await seed_eval_actors(db, payload)
