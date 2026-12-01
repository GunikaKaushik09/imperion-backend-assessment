from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # --- Database -----------------------------------------------------
    # Runtime identity: a NON-superuser, NOBYPASSRLS role (imperion_app).
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_secret@postgres:5432/imperion_leads"
    )
    # Owner / migration identity. Used by Alembic and by test seeding only.
    DATABASE_ADMIN_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    APP_DB_PASSWORD: str = "imperion_app_secret"  # password given to imperion_app by migration
    DB_NULL_POOL: bool = False  # True for Celery workers / tests (one event loop per task)

    REDIS_URL: str = "redis://redis:6379/0"

    # --- LLM ------------------------------------------------------------
    LLM_PROVIDER: str = "mock"  # "mock" | "openai"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    OPENAI_API_KEY: str | None = None
    OPENAI_BASE_URL: str = "https://api.openai.com/v1"
    LLM_MODEL: str = "gpt-4o-mini"
    LLM_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_VALIDATION_RETRIES: int = 2  # self-correction retries after the first call
    LLM_MAX_TRANSIENT_RETRIES: int = 3  # Celery-level retries for 429/5xx/timeouts
    LLM_RETRY_BASE_SECONDS: float = 1.0
    LLM_RETRY_MAX_SECONDS: float = 30.0

    # --- CRM delivery -----------------------------------------------------
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"  # dev default if tenant has none
    CRM_ALLOWED_HOSTS: str = ""  # comma separated; empty = any http(s) host
    CRM_TIMEOUT_SECONDS: float = 10.0
    MAX_DELIVERY_ATTEMPTS: int = 6
    CRM_RETRY_BASE_SECONDS: float = 1.0
    CRM_RETRY_MAX_SECONDS: float = 60.0
    OUTBOX_LEASE_SECONDS: int = 60

    # --- Reconciliation -----------------------------------------------------
    RECONCILE_SLA_SECONDS: int = 30
    RECONCILE_INTERVAL_SECONDS: int = 15
    RECONCILE_BATCH_SIZE: int = 100

    LOG_LEVEL: str = "INFO"


settings = Settings()
