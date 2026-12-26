"""Centralized environment-driven configuration using Pydantic Settings."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """Runtime configuration for ingestion, DuckDB warehouse, MinIO, and FastAPI."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Runtime & Logging
    healthcare_env: str = "development"
    healthcare_log_level: str = "INFO"
    healthcare_log_format: str = "json"

    # Absolute data paths (resolved from repo root unless overridden via env)
    healthcare_raw_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "data" / "raw" / "hcai"
    )
    healthcare_bronze_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "data" / "bronze"
    )
    healthcare_warehouse_path: Path = Field(
        default_factory=lambda: _default_project_root() / "data" / "warehouse" / "healthcare.duckdb"
    )
    healthcare_snapshot_path: Path = Field(
        default_factory=lambda: (
            _default_project_root() / "data" / "snapshots" / "healthcare_serving.duckdb"
        )
    )
    healthcare_export_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "data" / "exports" / "v1"
    )

    # External APIs
    fda_api_key: str | None = None
    fda_events_limit: int = Field(default=250, ge=1, le=1000)
    fda_recalls_limit: int = Field(default=100, ge=1, le=1000)
    cdc_cdi_limit: int = Field(default=500, ge=1, le=50000)
    http_timeout_seconds: int = Field(default=20, ge=1, le=120)
    http_max_retries: int = Field(default=3, ge=0, le=8)
    allow_mock_fallback: bool = False

    # MinIO / S3-compatible object store
    minio_enabled: bool = False
    minio_endpoint: str = "localhost:9000"
    minio_access_key: str = ""
    minio_secret_key: str = ""
    minio_bucket: str = "healthcare-lake"
    minio_secure: bool = False

    # FastAPI serving layer
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)
    api_root_path: str = ""
    cors_origins: str = "http://localhost:3000,http://127.0.0.1:3000"
    cors_origin_regex: str = r"^https://.*\.vercel\.app$"
    api_key: str | None = None

    @field_validator("fda_api_key", "api_key", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: str | None) -> str | None:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator(
        "healthcare_raw_dir",
        "healthcare_bronze_dir",
        "healthcare_warehouse_path",
        "healthcare_snapshot_path",
        "healthcare_export_dir",
        mode="after",
    )
    @classmethod
    def _resolve_path(cls, value: Path) -> Path:
        return value.expanduser().resolve()

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    def ensure_runtime_dirs(self) -> None:
        self.healthcare_bronze_dir.mkdir(parents=True, exist_ok=True)
        self.healthcare_warehouse_path.parent.mkdir(parents=True, exist_ok=True)
        self.healthcare_snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        self.healthcare_export_dir.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached runtime settings instance."""
    return Settings()
