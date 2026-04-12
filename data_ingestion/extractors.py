"""Incremental extraction from OLTP → staging.raw; shoes file with content-hash gate."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from configs.settings import Settings, get_settings
from monitoring.pipeline_log import get_logger

LOG = get_logger(__name__)

_COLS = ["id", "category", "subcategory", "likes_count", "discount", "raw_price"]
_ALLOWED_OLTP_TABLES = frozenset({"accessories", "jewelry"})


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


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
                "SELECT COALESCE(last_id, 0) FROM meta.source_watermark WHERE source_name = %s",
                (source_system,),
            )
            row = cur.fetchone()
            last_id = int(row[0]) if row else 0

            cur.execute(
                f"""
                SELECT id, category, subcategory, likes_count, discount, raw_price, updated_at
                FROM oltp.{oltp_table}
                WHERE id > %s
                ORDER BY id
                """,
                (last_id,),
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
            max_id = max(r[0] for r in rows)
            cur.execute(
                """
                UPDATE meta.source_watermark
                SET last_id = %s, last_extracted_at = now(), updated_at = now()
                WHERE source_name = %s
                """,
                (max_id, source_system),
            )
        conn.commit()
        LOG.info(
            "extract_incremental_oltp_done",
            source=source_system,
            rows_selected=extracted,
            rows_inserted_raw=landed,
            new_high_watermark=max_id,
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
    If seed shoes CSV changed (SHA-256), truncate oltp.shoes and reload.
    Returns rows loaded (0 if file unchanged).
    """
    settings = settings or get_settings()
    path = settings.data_dir / "shoes.csv"
    if not path.is_file():
        raise FileNotFoundError(f"Shoes seed file not found: {path}")

    digest = _file_sha256(path)
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT content_sha256 FROM meta.file_ingestion_ledger WHERE file_logical_name = %s",
                ("shoes_csv",),
            )
            row = cur.fetchone()
            if row and row[0] == digest:
                conn.commit()
                LOG.info("shoes_file_unchanged", sha256=digest[:16], batch_id=batch_id)
                return 0

            df = pd.read_csv(path, usecols=_COLS)
            df = df.drop_duplicates(subset=["id"], keep="last")

            cur.execute("TRUNCATE oltp.shoes")
            payload = []
            for rid, cat, sub, likes, disc, price in df[_COLS].itertuples(
                index=False, name=None
            ):
                payload.append(
                    (
                        int(rid),
                        str(cat),
                        str(sub) if sub is not None and not (isinstance(sub, float) and pd.isna(sub)) else None,
                        int(likes) if likes is not None and not (isinstance(likes, float) and pd.isna(likes)) else 0,
                        float(disc) if disc is not None and not (isinstance(disc, float) and pd.isna(disc)) else 0.0,
                        float(price),
                        datetime.now(timezone.utc),
                    )
                )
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
