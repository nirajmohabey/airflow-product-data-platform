-- Staging + meta objects (run against commerce_dw)
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS meta;

-- High-water marks for incremental extraction (id + timestamp)
CREATE TABLE IF NOT EXISTS meta.source_watermark (
    source_name         TEXT PRIMARY KEY,
    last_id             BIGINT NOT NULL DEFAULT 0,
    last_updated_at     TIMESTAMPTZ NOT NULL DEFAULT 'epoch'::timestamptz,
    last_extracted_at   TIMESTAMPTZ NOT NULL DEFAULT 'epoch'::timestamptz,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Shoes file ingestion ledger (incremental by content hash)
CREATE TABLE IF NOT EXISTS meta.file_ingestion_ledger (
    file_logical_name   TEXT PRIMARY KEY,
    content_sha256      TEXT NOT NULL,
    last_ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_batch_id       TEXT
);

-- Raw landing (partitioned logically by source_system + batch)
CREATE TABLE IF NOT EXISTS staging.stg_products_raw (
    product_nk          BIGINT NOT NULL,
    category            TEXT,
    subcategory         TEXT,
    likes_count         INTEGER,
    discount            NUMERIC(10, 2),
    raw_price           NUMERIC(14, 2),
    source_system       TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    extracted_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    oltp_updated_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_stg_raw_batch ON staging.stg_products_raw (batch_id);
CREATE INDEX IF NOT EXISTS idx_stg_raw_source ON staging.stg_products_raw (source_system, product_nk);
CREATE UNIQUE INDEX IF NOT EXISTS uq_stg_raw_batch_source_nk
    ON staging.stg_products_raw (batch_id, source_system, product_nk);

-- Curated staging after transforms (one batch snapshot per DAG run)
CREATE TABLE IF NOT EXISTS staging.stg_products_curated (
    product_nk          BIGINT NOT NULL,
    category            TEXT NOT NULL,
    subcategory         TEXT,
    likes_count         INTEGER NOT NULL,
    discount            NUMERIC(10, 2) NOT NULL,
    raw_price           NUMERIC(14, 2) NOT NULL,
    category_avg_price  NUMERIC(14, 2) NOT NULL,
    source_system       TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    extracted_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, product_nk, source_system)
);

CREATE INDEX IF NOT EXISTS idx_stg_curated_batch ON staging.stg_products_curated (batch_id);
