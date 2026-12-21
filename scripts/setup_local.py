"""Generate separate credentials for a fresh local stack without logging them."""

import os
import secrets
from pathlib import Path


def create_env(path: Path) -> None:
    keys = (
        "POSTGRES_SUPERUSER_PASSWORD", "POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD",
        "AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_SECRET_KEY", "MINIO_ROOT_PASSWORD",
    )
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as env:
        env.write(f"MINIO_ROOT_USER={secrets.token_hex(10)}\n")
        for key in keys:
            env.write(f"{key}={secrets.token_hex(32)}\n")


if __name__ == "__main__":
    try:
        create_env(Path(__file__).resolve().parents[1] / ".env")
    except FileExistsError:
        raise SystemExit("Existing .env preserved. Check README.md before rotating credentials.")
