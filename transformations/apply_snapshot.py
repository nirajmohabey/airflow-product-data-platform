"""Apply full OLTP → curated staging snapshot for one batch (transactional)."""

from __future__ import annotations

from typing import Any, Mapping

import psycopg2

from warehouse.db import read_sql

DELETE_BATCH = "DELETE FROM staging.stg_products_curated WHERE batch_id = %(batch_id)s"
INSERT_SNAPSHOT = read_sql("transformations/build_curated_snapshot.sql")


def apply_curated_snapshot(dsn: Mapping[str, Any], batch_id: str) -> int:
    """Delete prior rows for batch_id, then insert fresh snapshot. Returns curated row count."""
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(DELETE_BATCH, {"batch_id": batch_id})
            cur.execute(INSERT_SNAPSHOT, {"batch_id": batch_id})
            cur.execute(
                "SELECT COUNT(*) FROM staging.stg_products_curated WHERE batch_id = %s",
                (batch_id,),
            )
            (n,) = cur.fetchone()
        conn.commit()
        return int(n)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
