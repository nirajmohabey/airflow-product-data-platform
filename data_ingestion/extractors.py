"""Incremental extraction from OLTP → staging.raw; shoes file with content-hash gate."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any, Mapping

import psycopg2
from psycopg2.extras import execute_values

from configs.settings import Settings, get_settings
from data_ingestion.product_csv import replacement_rows
from monitoring.pipeline_log import get_logger

LOG = get_logger(__name__)

_ALLOWED_OLTP_TABLES = frozenset({"accessories", "jewelry"})


def extract_incremental_oltp(
    dsn: Mapping[str, Any],
    *,
    source_system: str,
    oltp_table: str,
    batch_id: str,
) -> int:
    """
    Copy rows from oltp.{table} with id > watermark into staging.stg_products_raw,
    then advance meta.source_watermark.
    """
    if oltp_table not in _ALLOWED_OLTP_TABLES:
        raise ValueError(f"oltp_table must be one of {_ALLOWED_OLTP_TABLES}, got {oltp_table!r}")
    if source_system != oltp_table:
        raise ValueError(
            f"source_system must match oltp_table for incremental OLTP extract "
            f"(got source_system={source_system!r}, oltp_table={oltp_table!r})"
        )
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    extracted = 0
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.source_watermark (source_name, last_id, last_extracted_at)
                VALUES (%s, 0, now())
                ON CONFLICT (source_name) DO NOTHING
                """,
                (source_system,),
            )
            cur.execute(
                "SELECT last_updated_at, last_id FROM meta.source_watermark WHERE source_name = %s",
                (source_system,),
            )
            last_updated_at, last_id = cur.fetchone()

            cur.execute(
                f"""
                SELECT id, category, subcategory, likes_count, discount, raw_price, updated_at
                FROM oltp.{oltp_table}
                WHERE (updated_at, id) > (%s, %s)
                ORDER BY updated_at, id
                """,
                (last_updated_at, last_id),
            )
            rows = cur.fetchall()
            if not rows:
                conn.commit()
                LOG.info(
                    "extract_incremental_oltp_empty",
                    source=source_system,
                    last_id=last_id,
                    batch_id=batch_id,
                )
                return 0

            payload = [
                (
                    r[0],
                    r[1],
                    r[2],
                    int(r[3]) if r[3] is not None else 0,
                    float(r[4]) if r[4] is not None else 0.0,
                    float(r[5]),
                    source_system,
                    batch_id,
                    datetime.now(timezone.utc),
                    r[6],
                )
                for r in rows
            ]
            execute_values(
                cur,
                """
                INSERT INTO staging.stg_products_raw (
                    product_nk, category, subcategory, likes_count, discount, raw_price,
                    source_system, batch_id, extracted_at, oltp_updated_at
                ) VALUES %s
                ON CONFLICT (batch_id, source_system, product_nk) DO NOTHING
                """,
                payload,
            )
            landed = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else -1
            extracted = len(payload)
            max_updated_at, max_id = rows[-1][6], rows[-1][0]
            cur.execute(
                """
                UPDATE meta.source_watermark
                SET last_updated_at = %s, last_id = %s, last_extracted_at = now(), updated_at = now()
                WHERE source_name = %s
                """,
                (max_updated_at, max_id, source_system),
            )
        conn.commit()
        LOG.info(
            "extract_incremental_oltp_done",
            source=source_system,
            rows_selected=extracted,
            rows_inserted_raw=landed,
            new_high_watermark=max_updated_at,
            last_id=max_id,
            batch_id=batch_id,
        )
        return extracted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def load_shoes_file_if_changed(
    dsn: Mapping[str, Any],
    *,
    batch_id: str,
    settings: Settings | None = None,
) -> int:
    """
    Validate and load a changed CSV, or repair an undersized baseline.
    Returns rows loaded (0 if file unchanged).
    """
    settings = settings or get_settings()
    path = settings.data_dir / "shoes.csv"
    if not path.is_file():
        raise FileNotFoundError(f"Shoes seed file not found: {path}")

    content = path.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("LOCK TABLE meta.file_ingestion_ledger IN SHARE ROW EXCLUSIVE MODE")
            cur.execute(
                "SELECT content_sha256 FROM meta.file_ingestion_ledger WHERE file_logical_name = %s",
                ("shoes_csv",),
            )
            row = cur.fetchone()
            if row and row[0] == digest:
                cur.execute("SELECT COUNT(*) FROM oltp.shoes")
                if cur.fetchone()[0] >= settings.dq_min_rows_shoes:
                    conn.commit()
                    LOG.info("shoes_file_unchanged", sha256=digest[:16], batch_id=batch_id)
                    return 0

            payload = replacement_rows(content, settings.dq_min_rows_shoes)
            cur.execute("TRUNCATE oltp.shoes")
            execute_values(
                cur,
                """
                INSERT INTO oltp.shoes (
                    id, category, subcategory, likes_count, discount, raw_price, updated_at
                ) VALUES %s
                """,
                payload,
            )
            cur.execute(
                """
                INSERT INTO meta.file_ingestion_ledger (file_logical_name, content_sha256, last_ingested_at, last_batch_id)
                VALUES ('shoes_csv', %s, now(), %s)
                ON CONFLICT (file_logical_name) DO UPDATE SET
                    content_sha256 = EXCLUDED.content_sha256,
                    last_ingested_at = now(),
                    last_batch_id = EXCLUDED.last_batch_id
                """,
                (digest, batch_id),
            )
            cur.execute(
                """
                UPDATE meta.source_watermark
                SET last_id = 0, last_extracted_at = now(), updated_at = now()
                WHERE source_name = 'shoes'
                """,
            )
        conn.commit()
        LOG.info("shoes_file_reloaded", rows=len(payload), sha256=digest[:16], batch_id=batch_id)
        return len(payload)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
