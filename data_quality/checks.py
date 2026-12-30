"""Fail-fast data quality gates (staging + post-merge)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

import psycopg2
from psycopg2.extras import RealDictCursor

from configs.settings import Settings, get_settings
from data_quality.constants import ALLOWED_SOURCE_SYSTEMS
from monitoring.pipeline_log import get_logger
from warehouse.db import read_sql

LOG = get_logger(__name__)


class DataQualityError(RuntimeError):
    """Raised when a validation rule fails; stops the DAG when unhandled."""


@dataclass
class DQResult:
    name: str
    passed: bool
    detail: str


_OLTP_TABLES: frozenset[str] = frozenset({"accessories", "jewelry", "shoes"})


def validate_oltp_baseline(dsn: Mapping[str, Any], settings: Settings | None = None) -> list[DQResult]:
    """Ensure OLTP has minimum row counts before extraction."""
    settings = settings or get_settings()
    conn = psycopg2.connect(**dsn)
    results: list[DQResult] = []
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            for table, minimum, label in (
                ("accessories", settings.dq_min_rows_accessories, "oltp.accessories"),
                ("jewelry", settings.dq_min_rows_jewelry, "oltp.jewelry"),
                ("shoes", settings.dq_min_rows_shoes, "oltp.shoes"),
            ):
                if table not in _OLTP_TABLES:
                    raise DataQualityError(f"Invalid OLTP table name in DQ config: {table!r}")
                cur.execute(f"SELECT COUNT(*) AS c FROM oltp.{table}")
                c = int(cur.fetchone()["c"])
                ok = c >= minimum
                msg = f"{label} row_count={c} min_required={minimum}"
                results.append(DQResult(label, ok, msg))
                if not ok:
                    raise DataQualityError(msg)
        return results
    finally:
        conn.close()


def validate_curated_snapshot(
    dsn: Mapping[str, Any],
    batch_id: str,
    settings: Settings | None = None,
) -> list[DQResult]:
    """
    Curated staging checks: non-empty snapshot, null keys, duplicate NKs, parity vs OLTP.
    """
    settings = settings or get_settings()
    conn = psycopg2.connect(**dsn)
    results: list[DQResult] = []
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT COUNT(*) AS c FROM staging.stg_products_curated WHERE batch_id = %s",
                (batch_id,),
            )
            curated_count = int(cur.fetchone()["c"])
            msg = f"curated row_count={curated_count} batch_id={batch_id}"
            if curated_count < 1:
                raise DataQualityError(f"Curated snapshot empty: {msg}")
            results.append(DQResult("curated_non_empty", True, msg))
            LOG.info("dq_curated_count", batch_id=batch_id, rows=curated_count)

            cur.execute(
                """
                SELECT COUNT(*) AS c
                FROM staging.stg_products_curated
                WHERE batch_id = %s
                  AND (product_nk IS NULL OR category IS NULL OR likes_count IS NULL
                       OR discount IS NULL OR raw_price IS NULL OR category_avg_price IS NULL)
                """,
                (batch_id,),
            )
            bad = int(cur.fetchone()["c"])
            if bad:
                raise DataQualityError(f"Nulls in required curated columns: {bad} rows")
            results.append(DQResult("curated_null_check", True, "no nulls in required fields"))

            cur.execute(
                """
                SELECT COUNT(*) AS c FROM (
                    SELECT product_nk, source_system, COUNT(*) AS n
                    FROM staging.stg_products_curated
                    WHERE batch_id = %s
                    GROUP BY 1, 2
                    HAVING COUNT(*) > 1
                ) x
                """,
                (batch_id,),
            )
            dup = int(cur.fetchone()["c"])
            if dup:
                raise DataQualityError(f"Duplicate natural keys in curated snapshot: {dup} groups")
            results.append(DQResult("curated_unique_nk", True, "no duplicate nk per source"))

            allowed = tuple(sorted(ALLOWED_SOURCE_SYSTEMS))
            placeholders = ",".join(["%s"] * len(allowed))
            cur.execute(
                f"""
                SELECT COUNT(*) AS c
                FROM staging.stg_products_curated
                WHERE batch_id = %s
                  AND (
                      source_system IS NULL
                      OR trim(source_system) = ''
                      OR source_system::text NOT IN ({placeholders})
                  )
                """,
                (batch_id, *allowed),
            )
            bad_src = int(cur.fetchone()["c"])
            if bad_src:
                raise DataQualityError(
                    f"Invalid or missing source_system in curated snapshot: {bad_src} rows"
                )
            results.append(DQResult("curated_source_system_enum", True, "source_system valid"))

            cur.execute(read_sql("warehouse/scd_validate_snapshot.sql"), {"batch_id": batch_id})
            parity = cur.fetchone()
            if parity["mismatched_keys"]:
                raise DataQualityError(
                    f"Curated snapshot key mismatch: curated={curated_count} "
                    f"oltp_union={parity['expected']} mismatched_keys={parity['mismatched_keys']}"
                )
            results.append(DQResult("curated_oltp_parity", True, f"keys match count={curated_count}"))

        return results
    finally:
        conn.close()


def validate_dim_warehouse_invariants(dsn: Mapping[str, Any]) -> list[DQResult]:
    """Post-SCD checks: at most one current row per (product_nk, source_system)."""
    conn = psycopg2.connect(**dsn)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT COUNT(*) AS c FROM (
                    SELECT product_nk, source_system, COUNT(*) AS n
                    FROM dwh.dim_product
                    WHERE is_current = TRUE
                    GROUP BY 1, 2
                    HAVING COUNT(*) > 1
                ) x
                """
            )
            bad = int(cur.fetchone()["c"])
            if bad:
                raise DataQualityError(
                    f"Multiple current versions for same (product_nk, source_system): {bad}"
                )
            cur.execute(
                """
                SELECT COUNT(*) AS c FROM dwh.dim_product d
                WHERE d.is_current = TRUE AND d.effective_end_date <> DATE '9999-12-31'
                """
            )
            bad_end = int(cur.fetchone()["c"])
            if bad_end:
                raise DataQualityError(f"Current rows with wrong end date: {bad_end}")

            cur.execute(
                """
                SELECT COUNT(*) AS c FROM dwh.dim_product
                WHERE is_current = FALSE AND effective_end_date = DATE '9999-12-31'
                """
            )
            bad_hist = int(cur.fetchone()["c"])
            if bad_hist:
                raise DataQualityError(
                    f"Historical rows must not use open end date 9999-12-31: {bad_hist} rows"
                )

            cur.execute(
                """
                SELECT COUNT(*) AS c FROM dwh.dim_product
                WHERE effective_start_date > effective_end_date
                """
            )
            bad_span = int(cur.fetchone()["c"])
            if bad_span:
                raise DataQualityError(
                    f"Invalid SCD2 date span (start > end): {bad_span} rows"
                )

            # Windows are half-open, so a version may start on the day the previous one ends.
            cur.execute(
                """
                SELECT COUNT(*) AS c FROM dwh.dim_product a
                JOIN dwh.dim_product b USING (product_nk, source_system)
                WHERE a.product_sk < b.product_sk
                  AND a.effective_start_date < b.effective_end_date
                  AND b.effective_start_date < a.effective_end_date
                  AND a.effective_start_date < a.effective_end_date
                  AND b.effective_start_date < b.effective_end_date
                """
            )
            overlaps = int(cur.fetchone()["c"])
            if overlaps:
                raise DataQualityError(f"Versions of one product overlap: {overlaps} pairs")

        return [DQResult("dim_scd2_invariants", True, "ok")]
    finally:
        conn.close()
