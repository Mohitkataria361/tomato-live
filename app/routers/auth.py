from uuid import uuid4

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import get_current_user, require_roles
from app.core.errors import AppError, ConflictError, ForbiddenError, UnauthorizedError
from app.core.security import create_access_token, hash_password, verify_password
from app.db.models import Customer, Restaurant, Rider, User, UserRole
from app.db.session import get_db
from app.schemas.auth import AuthResponse, LoginRequest, RegisterRequest, UserResponse
from app.schemas.common import ErrorResponse

router = APIRouter(
    prefix="/api/auth",
    tags=["Auth"],
    responses={
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    if payload.role == UserRole.ADMIN:
        raise ForbiddenError(
            message="Admin accounts cannot be self-registered",
            code="ADMIN_REGISTRATION_FORBIDDEN",
        )

    existing = await db.execute(select(User.id).where(User.email == payload.email.lower()))
    if existing.scalar_one_or_none() is not None:
        raise ConflictError(message="An account with this email already exists", code="EMAIL_TAKEN")

    if payload.role == UserRole.RESTAURANT and (payload.lat is None or payload.lng is None):
        raise AppError(
            code="LOCATION_REQUIRED",
            message="Restaurants must provide lat and lng on registration",
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    user_id = uuid4()
    user = User(
        id=user_id,
        email=payload.email.lower(),
        password_hash=hash_password(payload.password),
        name=payload.name.strip(),
        role=payload.role,
    )
    db.add(user)

    if payload.role == UserRole.CUSTOMER:
        db.add(Customer(id=user_id, default_lat=payload.lat, default_lng=payload.lng))
    elif payload.role == UserRole.RESTAURANT:
        assert payload.lat is not None and payload.lng is not None
        db.add(
            Restaurant(
                id=user_id,
                name=payload.name.strip(),
                lat=payload.lat,
                lng=payload.lng,
            )
        )
    elif payload.role == UserRole.RIDER:
        db.add(
            Rider(
                id=user_id,
                capacity=payload.capacity,
                active_orders=0,
                is_available=True,
                last_lat=payload.lat,
                last_lng=payload.lng,
            )
        )

    await db.commit()
    await db.refresh(user)

    token = create_access_token(user.id, user.role.value)
    return AuthResponse(access_token=token, user=UserResponse.model_validate(user))


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    result = await db.execute(select(User).where(User.email == payload.email.lower()))
    user = result.scalar_one_or_none()
    if user is None or not verify_password(payload.password, user.password_hash):
        raise UnauthorizedError(message="Invalid email or password", code="INVALID_CREDENTIALS")

    token = create_access_token(user.id, user.role.value)
    return AuthResponse(access_token=token, user=UserResponse.model_validate(user))


@router.get("/me", response_model=UserResponse)
async def get_me(current_user: User = Depends(get_current_user)) -> UserResponse:
    return UserResponse.model_validate(current_user)


@router.get("/admin-check")
async def admin_check(
    current_user: User = Depends(require_roles(UserRole.ADMIN)),
) -> dict[str, str]:
    """Verify admin role authorization (useful for smoke tests and ops checks)."""
    return {"status": "ok", "admin_id": str(current_user.id)}
