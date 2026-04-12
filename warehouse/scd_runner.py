"""Run SCD Type 2 merge as a single transaction (two statements)."""

from __future__ import annotations

from typing import Any, Mapping

import psycopg2

from warehouse.db import read_sql


def run_scd_type2_merge(dsn: Mapping[str, Any], batch_id: str) -> tuple[int, int]:
    """
    Returns (rows_closed, rows_inserted) from statement rowcounts.
    """
    close_sql = read_sql("warehouse/scd_close_changed.sql")
    insert_sql = read_sql("warehouse/scd_insert_new_current.sql")
    params = {"batch_id": batch_id}
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(close_sql, params)
            closed = cur.rowcount
            cur.execute(insert_sql, params)
            inserted = cur.rowcount
        conn.commit()
        return closed, inserted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
