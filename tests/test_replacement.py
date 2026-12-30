"""Validate replacement and recovery against a new, empty local test database."""
import os
from contextlib import closing

import psycopg2
import pytest

from configs.settings import Settings
from data_ingestion.extractors import load_shoes_file_if_changed
from data_ingestion.product_csv import replacement_rows
from data_quality import (DataQualityError, validate_curated_snapshot,
                          validate_dim_warehouse_invariants, validate_oltp_baseline)
from transformations.apply_snapshot import apply_curated_snapshot
from warehouse.db import read_sql
from warehouse.scd_runner import run_scd_type2_merge


def seed(n):
    return ("id,category,subcategory,likes_count,discount,raw_price\n"
            + "".join(f"{i},shoes,,1,0,20\n" for i in range(1, n+1))).encode()


@pytest.mark.parametrize("content", [
    b"", seed(0), seed(9), seed(9) + b"9,shoes,,1,0,20\n",
    seed(9) + b"10,shoes,,1,0,NaN\n", seed(9) + b"10.5,shoes,,1,0,20\n",
    seed(9) + b"10,,,1,0,20\n",
])
def test_invalid_replacement(content):
    with pytest.raises(DataQualityError):
        replacement_rows(content, 10)


def test_airflow_connection_reads_database_from_schema(monkeypatch):
    import sys
    from types import SimpleNamespace
    from unittest.mock import Mock

    connection = SimpleNamespace(host="localhost", port=5433, login="demo", password="", schema="commerce_dw")
    hook = Mock()
    hook.get_connection.return_value = connection
    monkeypatch.setitem(sys.modules, "airflow", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "airflow.sdk", SimpleNamespace(BaseHook=hook))
    import runpy
    from pathlib import Path

    runtime = runpy.run_path(str(Path(__file__).resolve().parents[1] / "orchestration/runtime.py"))
    assert runtime["postgres_dsn_from_airflow"]("example")["dbname"] == "commerce_dw"
    hook.get_connection.assert_called_once_with("example")


def test_exact_minimum_and_last_duplicate():
    rows = replacement_rows(seed(10) + b"1,shoes,,2,0,30\n", 10)
    assert len(rows) == 10
    assert rows[-1][:6] == (1, "shoes", None, 2, 0.0, 30.0)


@pytest.mark.skipif(os.getenv("PGDATABASE") != "product_pipeline_test",
                    reason="Requires a disposable local product_pipeline_test database")
def test_replacement_and_snapshot_recovery(tmp_path):
    dsn = dict(host="127.0.0.1", port=int(os.environ["PGPORT"]),
               dbname="product_pipeline_test", user=os.environ["PGUSER"],
               password=os.environ["PGPASSWORD"])
    settings = Settings(DATA_DIR=tmp_path, DQ_MIN_ROWS_SHOES=10)
    file = tmp_path / "shoes.csv"

    def load(batch):
        return load_shoes_file_if_changed(dsn, batch_id=batch, settings=settings)

    with closing(psycopg2.connect(**dsn)) as db, db.cursor() as cur:
        db.autocommit = True
        cur.execute("SELECT count(*) FROM pg_namespace WHERE nspname IN ('oltp','dwh','staging','meta')")
        assert cur.fetchone()[0] == 0, "Use a fresh database without product schemas"
        cur.execute(read_sql("docker/init/01_schema.sql"))
        for table in ("accessories", "jewelry"):
            cur.execute(f"INSERT INTO oltp.{table}(id,category,raw_price) VALUES(1,'other',10)")
        file.write_bytes(seed(20))
        assert load("original") == 20
        assert load("unchanged") == 0
        file.write_bytes(seed(1))
        with pytest.raises(DataQualityError):
            load("short")
        # Force an actual insert failure after TRUNCATE, exercising rollback.
        file.write_bytes(seed(10) + b"11,shoes,,1,0,1e20\n")
        with pytest.raises(psycopg2.DataError):
            load("overflow")
        cur.execute("SELECT count(*) FROM oltp.shoes")
        assert cur.fetchone() == (20,)
        cur.execute("SELECT last_batch_id FROM meta.file_ingestion_ledger")
        assert cur.fetchone() == ("original",)
        cur.execute("DELETE FROM oltp.shoes WHERE id > 1")
        with pytest.raises(DataQualityError):
            validate_oltp_baseline(dsn, settings)
        file.write_bytes(seed(20))
        assert load("repair") == 20
        validate_oltp_baseline(dsn, settings)

        def merge(batch, expected):
            apply_curated_snapshot(dsn, batch)
            validate_curated_snapshot(dsn, batch, settings)
            assert run_scd_type2_merge(dsn, batch) == expected
            assert run_scd_type2_merge(dsn, batch) == (0, 0)
            validate_dim_warehouse_invariants(dsn)

        merge("initial", (0, 22))
        with pytest.raises(DataQualityError):
            run_scd_type2_merge(dsn, "absent")
        apply_curated_snapshot(dsn, "incomplete")
        cur.execute("UPDATE staging.stg_products_curated SET product_nk=90 "
                    "WHERE batch_id='incomplete' AND source_system='shoes' AND product_nk=1")
        with pytest.raises(DataQualityError):
            validate_curated_snapshot(dsn, "incomplete", settings)
        with pytest.raises(DataQualityError):
            run_scd_type2_merge(dsn, "incomplete")
        file.write_bytes(seed(20).replace(b"\n1,shoes,,1,0,20\n", b"\n"))
        assert load("remove") == 19
        merge("remove", (1, 0))
        cur.execute("SELECT source_system FROM dwh.dim_product WHERE is_current AND product_nk=1 ORDER BY 1")
        assert cur.fetchall() == [("accessories",), ("jewelry",)]
        file.write_bytes(seed(20))
        assert load("restore") == 20
        merge("restore", (0, 1))
        cur.execute("UPDATE oltp.shoes SET likes_count=9 WHERE id=1")
        merge("change", (1, 1))
        cur.execute("SELECT count(*), count(*) FILTER (WHERE is_current) FROM dwh.dim_product "
                    "WHERE product_nk=1 AND source_system='shoes'")
        assert cur.fetchone() == (3, 1)

        # One price change moves the category average for all 20 shoes. Only that shoe gets a version.
        cur.execute("UPDATE oltp.shoes SET raw_price=120 WHERE id=2")
        merge("price", (1, 1))
        cur.execute("SELECT DISTINCT category_avg_price FROM dwh.dim_product WHERE is_current AND category='shoes'")
        assert cur.fetchall() == [(25,)]
        cur.execute("SELECT category_avg_price FROM dwh.dim_product WHERE NOT is_current AND product_nk=2 "
                    "AND source_system='shoes'")
        assert cur.fetchall() == [(20,)]
        cur.execute("SELECT count(*) FROM dwh.dim_product WHERE product_nk=3 AND source_system='shoes'")
        assert cur.fetchone() == (1,)
