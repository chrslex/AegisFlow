from decimal import Decimal
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Static demo FX table (units of USD per 1 unit of currency). Override with
# FX_RATES_JSON='{"SGD": "0.75", ...}' or replace with a live rates feed.
DEFAULT_FX_RATES: dict[str, Decimal] = {
    "USD": Decimal("1"),
    "SGD": Decimal("0.74"),
    "MYR": Decimal("0.22"),
    "HKD": Decimal("0.128"),
    "IDR": Decimal("0.000061"),
    "THB": Decimal("0.029"),
    "PHP": Decimal("0.017"),
    "CNY": Decimal("0.138"),
    "EUR": Decimal("1.08"),
    "GBP": Decimal("1.27"),
    "JPY": Decimal("0.0066"),
    "AUD": Decimal("0.65"),
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", case_sensitive=False)

    port: int = 8000
    log_level: str = "INFO"

    database_url: str = "postgres://aegis:aegis_secret@localhost:5432/aegisflow"
    db_pool_max: int = Field(default=10, ge=1)
    redis_url: str = "redis://localhost:6379/0"
    kafka_brokers: str = "localhost:9092"
    gateway_url: str = "http://localhost:8080"

    # Selects the embedding backend for the regulatory lookup. The risk
    # assessment itself always goes through the gateway, which has its own
    # LLM_PROVIDER switch.
    llm_provider: Literal["mock", "gemini"] = "mock"
    gemini_api_key: str = ""
    gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta"
    gemini_embedding_model: str = "text-embedding-004"

    topic_requested: str = "tx.evaluation.requested"
    topic_completed: str = "tx.agent.completed"
    topic_dlq: str = "tx.evaluation.dlq"
    consumer_group: str = "agent-py"

    # Concurrent evaluations in flight (each is I/O bound).
    agent_concurrency: int = Field(default=32, ge=1)
    max_attempts: int = Field(default=3, ge=1)
    retry_backoff_seconds: float = Field(default=0.5, ge=0)
    retry_backoff_max_seconds: float = Field(default=5.0, ge=0)

    gateway_tenant_id: str = "internal-agent"
    gateway_timeout_seconds: float = Field(default=30.0, gt=0)
    # The gateway's semantic cache keys on prompt similarity (cosine >= 0.92). Risk
    # prompts share most of their text (instructions + corridor rules), so very
    # different transactions (e.g. 150 vs 450,000, or a clean vs a structuring
    # note) can score >0.99 similar and would receive a stale verdict. Verdicts
    # therefore bypass the cache unless this is explicitly turned off.
    agent_bypass_cache: bool = True

    velocity_window_seconds: int = Field(default=24 * 3600, gt=0)
    regulatory_top_k: int = Field(default=3, ge=1, le=10)
    fx_rates_json: dict[str, Decimal] = Field(default_factory=lambda: dict(DEFAULT_FX_RATES))

    @field_validator("log_level")
    @classmethod
    def _upper(cls, v: str) -> str:
        return v.upper()

    @property
    def kafka_bootstrap(self) -> list[str]:
        return [b.strip() for b in self.kafka_brokers.split(",") if b.strip()]
