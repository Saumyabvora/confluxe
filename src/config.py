from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables with sensible defaults."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    DATABASE_URL: str = "postgresql+asyncpg://confluxe:confluxe@localhost:5432/order_ingestion"
    SHOPIFY_WEBHOOK_SECRET: str = ""
    SHOPIFY_API_KEY: str = ""
    SHOPIFY_API_VERSION: str = "2024-01"
    SHOPIFY_SHOP_DOMAIN: str = ""
    SHOPIFY_RATE_LIMIT_RATE: float = 2.0
    SHOPIFY_RATE_LIMIT_CAPACITY: int = 40

    WATCH_DIR: str = "./watch_dir/incoming"
    POLL_INTERVAL_SECONDS: int = 30

    RETRY_MAX_ATTEMPTS: int = 5
    RETRY_BASE_DELAY: float = 1.0
    RETRY_MAX_DELAY: float = 60.0

    LOG_LEVEL: str = "INFO"


settings = Settings()
