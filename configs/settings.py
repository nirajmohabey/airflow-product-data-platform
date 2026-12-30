"""Application settings from environment variables."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    """All configuration via env vars — suitable for 12-factor / K8s / Airflow."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Postgres (OLTP + staging + warehouse for local / single-cluster mode)
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_user: str = Field(default="platform", alias="POSTGRES_USER")
    postgres_password: str = Field(alias="POSTGRES_PASSWORD")
    postgres_db: str = Field(default="commerce_dw", alias="POSTGRES_DB")

    # Airflow connection id (PostgresHook)
    postgres_conn_id: str = Field(default="platform_postgres", alias="POSTGRES_CONN_ID")

    # Optional S3-compatible staging
    s3_endpoint_url: Optional[str] = Field(default=None, alias="S3_ENDPOINT_URL")
    s3_bucket_staging: str = Field(default="product-staging", alias="S3_BUCKET_STAGING")
    aws_access_key_id: Optional[str] = Field(default=None, alias="AWS_ACCESS_KEY_ID")
    aws_secret_access_key: Optional[str] = Field(default=None, alias="AWS_SECRET_ACCESS_KEY")
    aws_region: str = Field(default="us-east-1", alias="AWS_REGION")

    # Data directory (seed CSVs) — never hardcode machine paths
    data_dir: Path = Field(default_factory=lambda: _repo_root() / "data", alias="DATA_DIR")

    # Incremental: minimum rows per source per run (fail if below — catches silent failures)
    dq_min_rows_accessories: int = Field(default=1, alias="DQ_MIN_ROWS_ACCESSORIES")
    dq_min_rows_jewelry: int = Field(default=1, alias="DQ_MIN_ROWS_JEWELRY")
    dq_min_rows_shoes: int = Field(default=10, ge=1, alias="DQ_MIN_ROWS_SHOES")

    # Staging batches older than this are deleted after a successful run
    staging_retention_days: int = Field(default=7, ge=1, alias="STAGING_RETENTION_DAYS")

    # Logging
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    @field_validator("data_dir", mode="before")
    @classmethod
    def parse_data_dir(cls, v: object) -> Path:
        if isinstance(v, Path):
            return v.resolve()
        if v is None:
            return _repo_root() / "data"
        return Path(str(v)).resolve()

    @property
    def sqlalchemy_url(self) -> str:
        from urllib.parse import quote_plus

        pw = quote_plus(self.postgres_password)
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{pw}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def psycopg2_dsn(self) -> dict[str, object]:
        return {
            "host": self.postgres_host,
            "port": self.postgres_port,
            "user": self.postgres_user,
            "password": self.postgres_password,
            "dbname": self.postgres_db,
        }


@lru_cache
def get_settings() -> Settings:
    return Settings()
