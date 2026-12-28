"""Validates DAG parses under Airflow (skipped if apache-airflow is not installed)."""

import os

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag


def test_dag_bag_no_import_errors() -> None:
    os.environ.setdefault("POSTGRES_CONN_ID", "platform_postgres")

    from pathlib import Path

    dag_folder = Path(__file__).resolve().parents[1] / "orchestration" / "dags"
    bag = DagBag(dag_folder=str(dag_folder), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    assert "product_dim_scd2_etl" in bag.dags
    dag = bag.dags["product_dim_scd2_etl"]
    assert dag.get_task("validate_oltp_baseline").upstream_task_ids == {"load_shoes_seed_if_changed"}
