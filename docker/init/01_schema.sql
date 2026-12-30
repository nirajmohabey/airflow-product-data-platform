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
    last_updated_at TIMESTAMPTZ NOT NULL DEFAULT 'epoch'::timestamptz,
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
CREATE INDEX IF NOT EXISTS idx_stg_raw_extracted ON staging.stg_products_raw (extracted_at);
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
CREATE INDEX IF NOT EXISTS idx_stg_curated_extracted ON staging.stg_products_curated (extracted_at);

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

-- Kept the same as warehouse/history_objects.sql, which upgrades an existing database.
-- Version windows are half-open: the start day counts and the end day does not. A version that is
-- replaced on the day it opened is never the answer for a day, so each day has one version.
CREATE OR REPLACE FUNCTION dwh.dim_product_as_of(day DATE)
RETURNS SETOF dwh.dim_product
LANGUAGE sql STABLE
AS $$
    SELECT * FROM dwh.dim_product
    WHERE effective_start_date <= day AND day < effective_end_date
$$;

-- The extract finds changed rows by updated_at, so an update has to move it.
CREATE OR REPLACE FUNCTION oltp.touch_updated_at() RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.accessories
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.jewelry
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.shoes
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();
