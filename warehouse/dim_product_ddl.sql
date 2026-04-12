CREATE SCHEMA IF NOT EXISTS dwh;

-- SCD Type 2 dimension: surrogate key + composite natural key + versioning
CREATE TABLE IF NOT EXISTS dwh.dim_product (
    product_sk          BIGSERIAL PRIMARY KEY,
    product_nk          BIGINT NOT NULL,
    category            TEXT NOT NULL,
    subcategory         TEXT,
    likes_count         INTEGER NOT NULL,
    discount            NUMERIC(10, 2) NOT NULL,
    raw_price           NUMERIC(14, 2) NOT NULL,
    category_avg_price  NUMERIC(14, 2) NOT NULL,
    source_system       TEXT NOT NULL,
    effective_start_date DATE NOT NULL,
    effective_end_date   DATE NOT NULL,
    is_current          BOOLEAN NOT NULL DEFAULT TRUE,
    row_hash            TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

DROP INDEX IF EXISTS dwh.idx_dim_product_nk_current;
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_product_current_nk_source
    ON dwh.dim_product (product_nk, source_system) WHERE is_current;

CREATE INDEX IF NOT EXISTS idx_dim_product_nk_versions
    ON dwh.dim_product (product_nk, source_system, effective_start_date);
