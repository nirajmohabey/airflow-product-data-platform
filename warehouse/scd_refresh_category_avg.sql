-- Type 1 update: overwrite the category average on current rows without a new version.
-- Closed versions keep the average that applied when they were last current.
UPDATE dwh.dim_product d
SET
    category_avg_price = s.category_avg_price,
    updated_at = now()
FROM staging.stg_products_curated s
WHERE s.batch_id = %(batch_id)s
  AND d.is_current
  AND d.product_nk = s.product_nk
  AND d.source_system = s.source_system
  AND d.category_avg_price IS DISTINCT FROM s.category_avg_price;
