from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Dict

class TierConfig(BaseModel):
    rate_limit_per_minute: int
    token_capacity: int
    daily_budget_usd: float

class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    # General configuration
    environment: str = Field(default="development", env="ENV")
    app_name: str = "GenAI-Gateway"
    
    # Redis configuration
    redis_url: str = Field(default="redis://localhost:6379/0", env="REDIS_URL")
    
    # Primary Provider Configuration
    primary_provider_url: str = Field(default="http://localhost:8001", env="PRIMARY_PROVIDER_URL")
    primary_provider_api_key: str = Field(default="mock-primary-key", env="PRIMARY_PROVIDER_API_KEY")
    primary_provider_model: str = Field(default="llama-3", env="PRIMARY_PROVIDER_MODEL")
    
    # Fallback Provider Configuration
    fallback_provider_url: str = Field(default="http://localhost:8002", env="FALLBACK_PROVIDER_URL")
    fallback_provider_api_key: str = Field(default="mock-fallback-key", env="FALLBACK_PROVIDER_API_KEY")
    fallback_provider_model: str = Field(default="llama-3-fallback", env="FALLBACK_PROVIDER_MODEL")

    # Timeout settings
    request_timeout_seconds: float = Field(default=2.0, env="REQUEST_TIMEOUT_SECONDS") # Spikes > 2s triggers breaker

    # Circuit Breaker configurations
    breaker_failure_rate_threshold: float = Field(default=0.5, env="BREAKER_FAILURE_RATE_THRESHOLD") # 50% failures
    breaker_recovery_timeout_seconds: float = Field(default=10.0, env="BREAKER_RECOVERY_TIMEOUT_SECONDS")
    breaker_consecutive_failures_limit: int = Field(default=3, env="BREAKER_CONSECUTIVE_FAILURES_LIMIT")

    # Cost Estimation for FinOps (USD per 1k tokens)
    # Llama-3 prompt and completion token cost estimation
    cost_prompt_token_usd: float = 0.00015  # e.g., $0.15 per million tokens
    cost_completion_token_usd: float = 0.0006  # e.g., $0.60 per million tokens

    # Tier configurations (Default budget and rates)
    tiers: Dict[str, TierConfig] = {
        "free": TierConfig(
            rate_limit_per_minute=10,
            token_capacity=10,
            daily_budget_usd=1.00
        ),
        "standard": TierConfig(
            rate_limit_per_minute=100,
            token_capacity=100,
            daily_budget_usd=10.00
        ),
        "premium": TierConfig(
            rate_limit_per_minute=1000,
            token_capacity=1000,
            daily_budget_usd=100.00
        )
    }

settings = Settings()
