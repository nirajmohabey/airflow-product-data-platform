"""Airflow ↔ Postgres wiring (no credentials in code — from Connection / env)."""

from __future__ import annotations

from typing import Any

from airflow.hooks.base import BaseHook


def postgres_dsn_from_airflow(conn_id: str) -> dict[str, Any]:
    c = BaseHook.get_connection(conn_id)
    return {
        "host": c.host,
        "port": int(c.port or 5432),
        "user": c.login,
        "password": c.password or "",
        "dbname": c.database or "postgres",
    }
