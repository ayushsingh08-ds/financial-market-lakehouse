"""Configuration module for the Financial Market Lakehouse.

Loads environment variables with safe defaults and provides typed settings for paths,
API keys, symbols, retry policies, endpoints, and pipeline metadata.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List


@dataclass(frozen=True)
class Settings:
    """Application settings loaded from environment variables."""

    # Pipeline Metadata
    PIPELINE_NAME: str = os.getenv("PIPELINE_NAME", "financial_market_lakehouse")

    # Base Workspace & Storage Paths
    BASE_DIR: Path = Path(os.getenv("BASE_DIR", Path(__file__).resolve().parents[2]))
    STORAGE_DIR: Path = Path(os.getenv("STORAGE_DIR", BASE_DIR / "storage"))
    BRONZE_DIR: Path = Path(os.getenv("BRONZE_DIR", STORAGE_DIR / "bronze"))
    SILVER_DIR: Path = Path(os.getenv("SILVER_DIR", STORAGE_DIR / "silver"))
    GOLD_DIR: Path = Path(os.getenv("GOLD_DIR", STORAGE_DIR / "gold"))
    METADATA_DIR: Path = Path(os.getenv("METADATA_DIR", BASE_DIR / "metadata"))
    DUCKDB_PATH: Path = Path(os.getenv("DUCKDB_PATH", METADATA_DIR / "pipeline.duckdb"))

    # Market Data API Configurations
    ALPHA_VANTAGE_API_KEY: str = os.getenv("ALPHA_VANTAGE_API_KEY", "")
    ALPHA_VANTAGE_PACING_SECONDS: float = float(
        os.getenv("ALPHA_VANTAGE_PACING_SECONDS", "12.5")
    )
    DEFAULT_SYMBOLS: List[str] = field(
        default_factory=lambda: [
            sym.strip().upper()
            for sym in os.getenv(
                "DEFAULT_SYMBOLS", "AAPL,MSFT,GOOGL,AMZN,META,NVDA,TSLA"
            ).split(",")
            if sym.strip()
        ]
    )

    # API Retry & Resilience
    MAX_RETRIES: int = int(os.getenv("MAX_RETRIES", "3"))
    RETRY_BACKOFF_FACTOR: float = float(os.getenv("RETRY_BACKOFF_FACTOR", "2.0"))

    # Services & Endpoints
    USE_MINIO: bool = os.getenv("USE_MINIO", "false").lower() in ("1", "true", "yes")
    MINIO_ENDPOINT: str = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    MINIO_ROOT_USER: str = os.getenv("MINIO_ROOT_USER", "minioadmin")
    MINIO_ROOT_PASSWORD: str = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
    MINIO_BUCKET_NAME: str = os.getenv("MINIO_BUCKET_NAME", "financial-market-lakehouse")

    # Logging & Monitoring
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()
    PROMETHEUS_PORT: int = int(os.getenv("PROMETHEUS_PORT", "9090"))
    GRAFANA_PORT: int = int(os.getenv("GRAFANA_PORT", "3000"))

    # Notifications & Alerts
    SLACK_WEBHOOK_URL: str = os.getenv("SLACK_WEBHOOK_URL", "")

    # PostgreSQL Database Export Settings
    POSTGRES_URL: str = os.getenv("POSTGRES_URL", "")
    POSTGRES_SCHEMA: str = os.getenv("POSTGRES_SCHEMA", "public")

    # OpenRouter & AI Explanation Service Settings
    LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "openrouter")
    OPENROUTER_API_KEY: str = os.getenv("OPENROUTER_API_KEY", "")
    MODEL_NAME: str = os.getenv("MODEL_NAME", "deepseek/deepseek-r1-0528:free")
    AI_EXPLANATION_MODE: str = os.getenv("AI_EXPLANATION_MODE", "llm")
    OPENROUTER_SITE_URL: str = os.getenv("OPENROUTER_SITE_URL", "")
    OPENROUTER_APP_NAME: str = os.getenv("OPENROUTER_APP_NAME", "Financial Market Lakehouse")


# Global singleton instance for settings access
settings = Settings()
