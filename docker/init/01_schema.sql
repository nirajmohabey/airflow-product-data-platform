-- Commerce DW bootstrap (runs once on empty Postgres data dir)

CREATE SCHEMA IF NOT EXISTS oltp;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS oltp.accessories (
    id BIGINT PRIMARY KEY,
    category TEXT NOT NULL,
    subcategory TEXT,
    likes_count INTEGER NOT NULL DEFAULT 0,
    discount NUMERIC(10, 2) NOT NULL DEFAULT 0,
    raw_price NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.jewelry (
    id BIGINT PRIMARY KEY,
    category TEXT NOT NULL,
    subcategory TEXT,
    likes_count INTEGER NOT NULL DEFAULT 0,
    discount NUMERIC(10, 2) NOT NULL DEFAULT 0,
    raw_price NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS oltp.shoes (
    id BIGINT PRIMARY KEY,
    category TEXT NOT NULL,
    subcategory TEXT,
    likes_count INTEGER NOT NULL DEFAULT 0,
    discount NUMERIC(10, 2) NOT NULL DEFAULT 0,
    raw_price NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.source_watermark (
    source_name TEXT PRIMARY KEY,
    last_id BIGINT NOT NULL DEFAULT 0,
    last_extracted_at TIMESTAMPTZ NOT NULL DEFAULT 'epoch'::timestamptz,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.file_ingestion_ledger (
    file_logical_name TEXT PRIMARY KEY,
    content_sha256 TEXT NOT NULL,
    last_ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_batch_id TEXT
);

CREATE TABLE IF NOT EXISTS staging.stg_products_raw (
    product_nk BIGINT NOT NULL,
    category TEXT,
    subcategory TEXT,
    likes_count INTEGER,
    discount NUMERIC(10, 2),
    raw_price NUMERIC(14, 2),
    source_system TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    oltp_updated_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_stg_raw_batch ON staging.stg_products_raw (batch_id);
CREATE INDEX IF NOT EXISTS idx_stg_raw_source ON staging.stg_products_raw (source_system, product_nk);
CREATE UNIQUE INDEX IF NOT EXISTS uq_stg_raw_batch_source_nk
    ON staging.stg_products_raw (batch_id, source_system, product_nk);

CREATE TABLE IF NOT EXISTS staging.stg_products_curated (
    product_nk BIGINT NOT NULL,
    category TEXT NOT NULL,
    subcategory TEXT,
    likes_count INTEGER NOT NULL,
    discount NUMERIC(10, 2) NOT NULL,
    raw_price NUMERIC(14, 2) NOT NULL,
    category_avg_price NUMERIC(14, 2) NOT NULL,
    source_system TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, product_nk, source_system)
);

CREATE INDEX IF NOT EXISTS idx_stg_curated_batch ON staging.stg_products_curated (batch_id);

CREATE TABLE IF NOT EXISTS dwh.dim_product (
    product_sk BIGSERIAL PRIMARY KEY,
    product_nk BIGINT NOT NULL,
    category TEXT NOT NULL,
    subcategory TEXT,
    likes_count INTEGER NOT NULL,
    discount NUMERIC(10, 2) NOT NULL,
    raw_price NUMERIC(14, 2) NOT NULL,
    category_avg_price NUMERIC(14, 2) NOT NULL,
    source_system TEXT NOT NULL,
    effective_start_date DATE NOT NULL,
    effective_end_date DATE NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    row_hash TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Enforce exactly one current version per (product_nk, source_system)
DROP INDEX IF EXISTS dwh.idx_dim_product_nk_current;
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_product_current_nk_source
    ON dwh.dim_product (product_nk, source_system) WHERE is_current;

CREATE INDEX IF NOT EXISTS idx_dim_product_nk_versions
    ON dwh.dim_product (product_nk, source_system, effective_start_date);
