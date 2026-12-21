"""Optional landing of incremental raw rows to S3-compatible storage (MinIO / AWS)."""

from __future__ import annotations

import io
from typing import Any, Mapping

import boto3
import pandas as pd
import psycopg2

from configs.settings import Settings, get_settings
from monitoring.pipeline_log import get_logger

LOG = get_logger(__name__)


def export_raw_batch_parquet(
    dsn: Mapping[str, Any],
    batch_id: str,
    settings: Settings | None = None,
) -> str | None:
    """
    If S3 is configured, write staging.stg_products_raw for this batch to
    s3://{bucket}/raw/batch_id={batch_id}/part.parquet. Otherwise no-op.
    Returns S3 URI or None.
    """
    settings = settings or get_settings()
    if not settings.s3_endpoint_url:
        LOG.info(
            "s3_export_skipped",
            batch_id=batch_id,
            reason="S3_ENDPOINT_URL unset",
        )
        return None
    if not settings.aws_access_key_id or not settings.aws_secret_access_key:
        raise ValueError("Configure a bucket-scoped exporter access key and secret")

    conn = psycopg2.connect(**dsn)
    try:
        df = pd.read_sql(
            """
            SELECT product_nk, category, subcategory, likes_count, discount, raw_price,
                   source_system, batch_id, extracted_at, oltp_updated_at
            FROM staging.stg_products_raw
            WHERE batch_id = %(bid)s
            """,
            conn,
            params={"bid": batch_id},
        )
    finally:
        conn.close()

    if df.empty:
        LOG.info("s3_export_empty_raw", batch_id=batch_id)
        return None

    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    key = f"raw/batch_id={batch_id}/incremental.parquet"

    session = boto3.session.Session(
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        region_name=settings.aws_region,
    )
    client = session.client("s3", endpoint_url=settings.s3_endpoint_url)
    client.upload_fileobj(buf, settings.s3_bucket_staging, key)
    uri = f"s3://{settings.s3_bucket_staging}/{key}"
    LOG.info("s3_export_done", uri=uri, rows=len(df))
    return uri
