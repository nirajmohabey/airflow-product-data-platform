#!/usr/bin/env python3
"""Load seed CSVs into oltp.* (idempotent replace per table). Run after Postgres is up."""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running without installed package layout
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import psycopg2
from psycopg2.extras import execute_values

from configs.settings import get_settings
from data_ingestion.product_csv import replacement_rows


def load_table(dsn: dict, table: str, csv_path: Path) -> int:
    if table not in {"accessories", "jewelry", "shoes"}:
        raise ValueError("Unknown product table")
    minimum = getattr(get_settings(), f"dq_min_rows_{table}")
    rows = replacement_rows(csv_path.read_bytes(), minimum)
    conn = psycopg2.connect(**dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE oltp.{table}")
            execute_values(
                cur,
                f"""
                INSERT INTO oltp.{table} (
                    id, category, subcategory, likes_count, discount, raw_price, updated_at
                ) VALUES %s
                """,
                rows,
            )
        conn.commit()
        return len(rows)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def reset_pipeline_cursors(dsn: dict) -> None:
    """Reset incremental cursors after full OLTP reload (re-seed)."""
    conn = psycopg2.connect(**dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.source_watermark (source_name, last_id, last_extracted_at)
                VALUES ('accessories', 0, now()), ('jewelry', 0, now()), ('shoes', 0, now())
                ON CONFLICT (source_name) DO UPDATE SET
                    last_id = 0,
                    last_updated_at = 'epoch',
                    last_extracted_at = now(),
                    updated_at = now()
                """
            )
            cur.execute(
                "DELETE FROM meta.file_ingestion_ledger WHERE file_logical_name = 'shoes_csv'"
            )
    finally:
        conn.close()


def main() -> None:
    s = get_settings()
    dsn = s.psycopg2_dsn
    data = s.data_dir
    n_acc = load_table(dsn, "accessories", data / "accessories.csv")
    n_jew = load_table(dsn, "jewelry", data / "jewelry.csv")
    n_shoes = load_table(dsn, "shoes", data / "shoes.csv")
    reset_pipeline_cursors(dsn)
    print(f"Loaded oltp: accessories={n_acc}, jewelry={n_jew}, shoes={n_shoes}")


if __name__ == "__main__":
    main()
