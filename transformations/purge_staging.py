"""Remove old staging batches. The warehouse keeps the history, so staging only needs recent runs."""

from __future__ import annotations

from typing import Any, Mapping

import psycopg2

TABLES = ("staging.stg_products_raw", "staging.stg_products_curated")


def purge_old_batches(dsn: Mapping[str, Any], batch_id: str, retention_days: int) -> dict[str, int]:
    """Delete rows older than the retention, never the current batch. Return rows deleted per table."""
    if retention_days < 1:
        raise ValueError("Keep staging for at least one day")
    conn = psycopg2.connect(**dsn)
    try:
        with conn, conn.cursor() as cur:
            deleted = {}
            for table in TABLES:
                cur.execute(
                    f"DELETE FROM {table} WHERE extracted_at < now() - make_interval(days => %s) AND batch_id <> %s",
                    (retention_days, batch_id),
                )
                deleted[table] = cur.rowcount
        return deleted
    finally:
        conn.close()
