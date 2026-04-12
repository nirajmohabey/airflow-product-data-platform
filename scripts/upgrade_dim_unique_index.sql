-- Run manually against an existing database that still has idx_dim_product_nk_current only.
-- Example: psql postgresql://platform:***@localhost:5432/commerce_dw -f scripts/upgrade_dim_unique_index.sql

DROP INDEX IF EXISTS dwh.idx_dim_product_nk_current;
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_product_current_nk_source
    ON dwh.dim_product (product_nk, source_system) WHERE is_current;

DROP INDEX IF EXISTS dwh.idx_dim_product_nk_versions;
CREATE INDEX IF NOT EXISTS idx_dim_product_nk_versions
    ON dwh.dim_product (product_nk, source_system, effective_start_date);
