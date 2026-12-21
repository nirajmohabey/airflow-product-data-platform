import json
from pathlib import Path

import pytest
import yaml

from configs.settings import Settings
from data_ingestion.s3_export import export_raw_batch_parquet
from scripts.setup_local import create_env


@pytest.fixture
def services(repo_root):
    return yaml.safe_load((repo_root / "docker-compose.yml").read_text())["services"]


def test_local_ports_and_private_environment(services):
    for service in services.values():
        assert all(port.startswith("127.0.0.1:") for port in service.get("ports", []))
        assert all(mount.split(":")[0] not in (".", "./") for mount in service.get("volumes", []))
    for name in ("airflow-scheduler", "airflow-webserver"):
        env = services[name]["environment"]
        assert "AIRFLOW_ADMIN_PASSWORD" not in env
        assert "MINIO_ROOT" not in str(env)
        assert "POSTGRES_SUPERUSER_PASSWORD" not in str(env)
        assert "${AIRFLOW_DB_PASSWORD:?" in env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
        assert "${POSTGRES_PASSWORD:?" in env["AIRFLOW_CONN_PLATFORM_POSTGRES"]


def test_required_generated_values_and_first_run_only(services, tmp_path: Path):
    path = tmp_path / ".env"
    create_env(path)
    values = dict(line.split("=") for line in path.read_text().splitlines())
    assert len(set(values.values())) == 7
    with pytest.raises(FileExistsError):
        create_env(path)
    for key in values:
        assert "${" + key + ":?" in str(services)
    init = services["airflow-init"]
    assert init["command"][0] == "-ec"
    assert "|| true" not in init["command"][1]
    assert "airflow users list" in init["command"][1]
    assert "AIRFLOW_ADMIN_PASSWORD" in init["environment"]


def test_app_roles_and_exporter_policy(repo_root, services):
    assert services["postgres"]["environment"]["POSTGRES_USER"] == "postgres"
    sql = (repo_root / "docker/init/02_airflow_meta.sql").read_text()
    for name in ("platform", "airflow"):
        assert f"CREATE ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE" in sql
        assert f"PASSWORD :'{name}_password'" in sql
    policy = json.loads((repo_root / "docker/minio-export-policy.json").read_text())
    statement, = policy["Statement"]
    assert statement["Resource"] == ["arn:aws:s3:::product-staging/raw/*"]
    assert set(statement["Action"]) == {"s3:PutObject", "s3:AbortMultipartUpload"}


def test_optional_export_skips_or_requires_complete_credentials():
    settings = Settings(_env_file=None, S3_ENDPOINT_URL="", AWS_ACCESS_KEY_ID="", AWS_SECRET_ACCESS_KEY="")
    assert export_raw_batch_parquet({}, "test", settings) is None
    settings.s3_endpoint_url = "http://minio:9000"
    with pytest.raises(ValueError, match="bucket-scoped"):
        export_raw_batch_parquet({}, "test", settings)
