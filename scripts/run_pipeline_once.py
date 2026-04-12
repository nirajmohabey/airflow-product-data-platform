#!/usr/bin/env python3
"""Run the full pipeline once without Airflow (CI / smoke). Requires seeded OLTP."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from configs.settings import get_settings
from data_ingestion.extractors import extract_incremental_oltp, load_shoes_file_if_changed
from data_ingestion.s3_export import export_raw_batch_parquet
from data_quality.checks import (
    validate_curated_snapshot,
    validate_dim_warehouse_invariants,
    validate_oltp_baseline,
)
from transformations.apply_snapshot import apply_curated_snapshot
from warehouse.scd_runner import run_scd_type2_merge


def main() -> None:
    settings = get_settings()
    dsn = settings.psycopg2_dsn
    batch_id = f"manual_{uuid.uuid4().hex[:12]}"

    validate_oltp_baseline(dsn, settings)
    extract_incremental_oltp(
        dsn,
        source_system="accessories",
        oltp_table="accessories",
        batch_id=batch_id,
    )
    extract_incremental_oltp(
        dsn,
        source_system="jewelry",
        oltp_table="jewelry",
        batch_id=batch_id,
    )
    load_shoes_file_if_changed(dsn, batch_id=batch_id, settings=settings)
    export_raw_batch_parquet(dsn, batch_id, settings)
    n = apply_curated_snapshot(dsn, batch_id)
    validate_curated_snapshot(dsn, batch_id, settings)
    closed, ins = run_scd_type2_merge(dsn, batch_id)
    validate_dim_warehouse_invariants(dsn)
    print(
        f"OK batch_id={batch_id} curated_rows={n} scd_closed={closed} scd_inserted={ins}"
    )


if __name__ == "__main__":
    main()
