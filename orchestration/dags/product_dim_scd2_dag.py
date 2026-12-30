"""
Product dimension SCD Type 2 pipeline — production-style DAG.

Flow: shoes file gate → OLTP baseline DQ → parallel incremental extract →
optional S3 landing → curated snapshot → staging DQ → SCD merge → warehouse DQ.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from airflow.sdk import dag, task

from configs.settings import get_settings
from data_ingestion.extractors import extract_incremental_oltp, load_shoes_file_if_changed
from data_ingestion.s3_export import export_raw_batch_parquet
from data_quality.checks import (
    validate_curated_snapshot,
    validate_dim_warehouse_invariants,
    validate_oltp_baseline,
)
from monitoring.pipeline_log import configure_root_logging, get_logger
from orchestration.runtime import postgres_dsn_from_airflow
from transformations.apply_snapshot import apply_curated_snapshot
from transformations.purge_staging import purge_old_batches
from warehouse.scd_runner import run_scd_type2_merge

# Avoid requiring full Settings (e.g. POSTGRES_PASSWORD) at DAG parse time in dev tools.
configure_root_logging(os.environ.get("LOG_LEVEL", "INFO"))
LOG = get_logger("dag.product_dim_scd2")


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}


@dag(
    dag_id="product_dim_scd2_etl",
    default_args=default_args,
    description="Incremental extract → curated snapshot → SCD Type 2 merge into dwh.dim_product",
    schedule=timedelta(hours=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["commerce", "scd2", "postgres", "platform"],
    doc_md=__doc__,
)
def product_dim_scd2_etl():
    @task(task_id="validate_oltp_baseline")
    def task_validate_oltp_baseline() -> str:
        settings = get_settings()
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        validate_oltp_baseline(dsn, settings)
        LOG.info("dq_oltp_ok")
        return "ok"

    @task(task_id="extract_incremental_accessories")
    def task_extract_accessories(**context) -> int:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        n = extract_incremental_oltp(
            dsn,
            source_system="accessories",
            oltp_table="accessories",
            batch_id=batch_id,
        )
        LOG.info("extract_accessories", rows=n, batch_id=batch_id)
        return n

    @task(task_id="extract_incremental_jewelry")
    def task_extract_jewelry(**context) -> int:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        n = extract_incremental_oltp(
            dsn,
            source_system="jewelry",
            oltp_table="jewelry",
            batch_id=batch_id,
        )
        LOG.info("extract_jewelry", rows=n, batch_id=batch_id)
        return n

    @task(task_id="load_shoes_seed_if_changed", execution_timeout=timedelta(hours=2))
    def task_load_shoes(**context) -> int:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        n = load_shoes_file_if_changed(dsn, batch_id=batch_id, settings=settings)
        LOG.info("load_shoes", rows_loaded=n, batch_id=batch_id)
        return n

    @task(task_id="optional_export_raw_to_object_store")
    def task_export_raw(**context) -> str | None:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        uri = export_raw_batch_parquet(dsn, batch_id, settings)
        LOG.info("export_raw_stage_complete", batch_id=batch_id, s3_uri=uri)
        return uri

    @task(task_id="build_curated_snapshot")
    def task_build_curated(**context) -> int:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        n = apply_curated_snapshot(dsn, batch_id)
        LOG.info("curated_snapshot", rows=n, batch_id=batch_id)
        return n

    @task(task_id="validate_curated_staging")
    def task_dq_curated(**context) -> str:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        validate_curated_snapshot(dsn, batch_id, settings)
        LOG.info("dq_curated_ok", batch_id=batch_id)
        return "ok"

    @task(task_id="merge_scd_type2")
    def task_merge_scd(**context) -> dict:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        closed, inserted = run_scd_type2_merge(dsn, batch_id)
        LOG.info("scd_merge", closed=closed, inserted=inserted, batch_id=batch_id)
        return {"rows_closed": closed, "rows_inserted": inserted}

    @task(task_id="validate_dim_invariants")
    def task_dq_dim(**context) -> str:
        settings = get_settings()
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        validate_dim_warehouse_invariants(dsn)
        LOG.info("dq_dim_ok")
        return "ok"

    @task(task_id="purge_old_staging")
    def task_purge_staging(**context) -> dict:
        settings = get_settings()
        batch_id = context["run_id"]
        dsn = postgres_dsn_from_airflow(settings.postgres_conn_id)
        deleted = purge_old_batches(dsn, batch_id, settings.staging_retention_days)
        LOG.info("staging_purged", batch_id=batch_id, **{name.split(".")[1]: n for name, n in deleted.items()})
        return deleted

    t0 = task_validate_oltp_baseline()
    ta = task_extract_accessories()
    tj = task_extract_jewelry()
    ts = task_load_shoes()
    ts >> t0 >> [ta, tj]
    traw = task_export_raw()
    [ta, tj] >> traw
    tc = task_build_curated()
    traw >> tc
    tdq = task_dq_curated()
    tc >> tdq
    tm = task_merge_scd()
    tdq >> tm
    tf = task_dq_dim()
    tm >> tf >> task_purge_staging()


product_dim_scd2_etl_dag = product_dim_scd2_etl()
