from pathlib import Path


def test_sql_artifacts_exist(repo_root: Path) -> None:
    for rel in (
        "docker/init/01_schema.sql",
        "transformations/build_curated_snapshot.sql",
        "warehouse/scd_close_changed.sql",
        "warehouse/scd_insert_new_current.sql",
        "staging/ddl.sql",
        "warehouse/dim_product_ddl.sql",
    ):
        p = repo_root / rel
        assert p.is_file(), rel
        assert p.read_text(encoding="utf-8").strip(), f"empty: {rel}"

    close_sql = (repo_root / "warehouse/scd_close_changed.sql").read_text(encoding="utf-8")
    assert "d.source_system = s.source_system" in close_sql
    insert_sql = (repo_root / "warehouse/scd_insert_new_current.sql").read_text(encoding="utf-8")
    assert "d.source_system = s.source_system" in insert_sql
    schema = (repo_root / "docker/init/01_schema.sql").read_text(encoding="utf-8")
    assert "uq_dim_product_current_nk_source" in schema


def test_settings_load() -> None:
    from configs.settings import get_settings

    s = get_settings()
    assert s.postgres_db == "commerce_dw"
    assert "commerce_dw" in s.sqlalchemy_url


def test_data_quality_error_type() -> None:
    from data_quality.checks import DataQualityError

    assert issubclass(DataQualityError, RuntimeError)
