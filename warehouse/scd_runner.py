"""Validate a full product snapshot and apply the SCD Type 2 merge atomically."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import psycopg2

from data_quality import DataQualityError
from warehouse.db import read_sql


def run_scd_type2_merge(dsn: Mapping[str, Any], batch_id: str) -> tuple[int, int]:
    """Return (rows_closed, rows_inserted), rejecting empty or incomplete batches."""
    validate_sql = read_sql("warehouse/scd_validate_snapshot.sql")
    close_sql = read_sql("warehouse/scd_close_changed.sql")
    insert_sql = read_sql("warehouse/scd_insert_new_current.sql")
    refresh_sql = read_sql("warehouse/scd_refresh_category_avg.sql")
    params = {"batch_id": batch_id}
    conn = psycopg2.connect(**dsn)
    try:
        # Both writes must see the same staging rows as the completeness check.
        conn.set_session(isolation_level="REPEATABLE READ", autocommit=False)
        with conn.cursor() as cur:
            cur.execute(validate_sql, params)
            curated, expected, mismatched = cur.fetchone()
            if not curated:
                raise DataQualityError(f"Curated snapshot empty: batch_id={batch_id}")
            if mismatched:
                raise DataQualityError(
                    f"Curated snapshot key mismatch: curated={curated} oltp_union={expected} "
                    f"mismatched_keys={mismatched} batch_id={batch_id}"
                )
            cur.execute(close_sql, params)
            closed = cur.rowcount
            cur.execute(insert_sql, params)
            inserted = cur.rowcount
            cur.execute(refresh_sql, params)
        conn.commit()
        return closed, inserted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
