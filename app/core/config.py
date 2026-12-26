from functools import lru_cache
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "Tomato Live API"
    app_version: str = "0.1.0"
    environment: str = "development"
    debug: bool = False
    log_level: str = "INFO"

    # Security / JWT
    jwt_secret: str = "dev-insecure-secret-change-in-production"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # Database & Redis
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"
    redis_url: str = "redis://localhost:6379/0"

    # Test / evaluation hooks
    enable_eval_hooks: bool = False

    # Payments (M6)
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    payment_webhook_tolerance_seconds: int = 300

    # AI Support (M7)
    gemini_api_key: str | None = None
    gemini_model: str = "gemini-2.0-flash"

    # Dispatch & Geo (M3/M4/M5)
    run_dispatch_worker: bool = True
    rider_offline_ttl_seconds: int = 60
    offer_timeout_seconds: int = 30
    dispatch_initial_radius_km: float = 5.0
    dispatch_max_radius_km: float = 25.0
    dispatch_no_rider_retry_seconds: int = 3
    dispatch_poll_interval_seconds: float = 0.25
    avg_city_speed_kmh: float = 25.0
    pickup_buffer_seconds: int = 60

    # Rate Limiting (Bonus - Redis sliding window)
    rate_limit_enabled: bool = True
    rate_limit_default_per_minute: int = 300
    rate_limit_location_per_minute: int = 1200
    rate_limit_auth_per_minute: int = 60
    rate_limit_support_per_minute: int = 30

    # CORS
    cors_origins: str = "*"

    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        if not isinstance(value, str):
            return value
        url = value.strip()
        if url.startswith("postgres://"):
            url = "postgresql+asyncpg://" + url[len("postgres://") :]
        elif url.startswith("postgresql://"):
            url = "postgresql+asyncpg://" + url[len("postgresql://") :]

        # asyncpg does not accept libpq query params like sslmode or channel_binding (added by Neon).
        if url.startswith("postgresql+asyncpg://"):
            parts = urlsplit(url)
            if parts.query:
                params = []
                for k, v in parse_qsl(parts.query, keep_blank_values=True):
                    key = k.lower()
                    if key == "channel_binding":
                        continue
                    if key == "sslmode":
                        params.append(("ssl", "require" if v in ("require", "verify-ca", "verify-full") else v))
                    else:
                        params.append((k, v))
                url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment))
        return url

    @property
    def cors_origin_list(self) -> list[str]:
        raw = self.cors_origins.strip()
        if not raw or raw == "*":
            return ["*"]
        return [item.strip() for item in raw.split(",") if item.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
