"""Configuration module.

Loads environment variables and exposes a typed settings object.
Using Pydantic `BaseSettings` for environment-driven configuration.
"""
from __future__ import annotations

from pydantic import BaseSettings, Field
from typing import List


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    # Kafka
    # Accept a comma-separated string for bootstrap servers and parse to list below
    KAFKA_BOOTSTRAP_SERVERS: str = Field("kafka:9092", env="KAFKA_BOOTSTRAP_SERVERS")
    KAFKA_TOPIC: str = Field("heartbeats", env="KAFKA_TOPIC")
    KAFKA_DLQ_TOPIC: str = Field("heartbeats.dlq", env="KAFKA_DLQ_TOPIC")

    # Postgres
    POSTGRES_HOST: str = Field("postgres", env="POSTGRES_HOST")
    POSTGRES_PORT: int = Field(5432, env="POSTGRES_PORT")
    POSTGRES_USER: str = Field(..., env="POSTGRES_USER")
    POSTGRES_PASSWORD: str = Field(..., env="POSTGRES_PASSWORD")
    POSTGRES_DB: str = Field(..., env="POSTGRES_DB")
    # Postgres connection pool sizing
    POSTGRES_POOL_MIN: int = Field(1, env="POSTGRES_POOL_MIN")
    POSTGRES_POOL_MAX: int = Field(5, env="POSTGRES_POOL_MAX")

    # Logging
    LOG_LEVEL: str = Field("INFO", env="LOG_LEVEL")

    # App
    SERVICE_NAME: str = Field("heartbeat-monitor", env="SERVICE_NAME")
    GENERATOR_FREQUENCY_MS: int = Field(1000, env="GENERATOR_FREQUENCY_MS")
    # Consumer
    CONSUMER_GROUP: str = Field("heartbeat-consumer-group", env="CONSUMER_GROUP")

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


def get_settings() -> Settings:
    """Return a cached settings instance.

    Importers should call this instead of instantiating `Settings` directly.
    """

    global _settings  # pragma: no cover - simple cache

    try:
        return _settings
    except NameError:
        _settings = Settings()
        return _settings


def parse_bootstrap_servers(settings: Settings) -> List[str]:
    """Return bootstrap servers as a list parsed from comma-separated string."""
    raw = settings.KAFKA_BOOTSTRAP_SERVERS or ""
    return [s.strip() for s in raw.split(",") if s.strip()]
