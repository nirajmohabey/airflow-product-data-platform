-- category_avg_price is left out on purpose. It moves for every product in a category when one
-- price changes, so comparing it would open a new version of the whole category.
-- scd_refresh_category_avg.sql keeps it current instead.
-- A validated full batch retains only unchanged current versions. A missing
-- (product_nk, source_system) closes its history without inserting a replacement.
UPDATE dwh.dim_product d
SET
    effective_end_date = CURRENT_DATE,
    is_current = FALSE,
    updated_at = now()
WHERE d.is_current
  AND EXISTS (
      SELECT 1 FROM staging.stg_products_curated WHERE batch_id = %(batch_id)s
  )
  AND NOT EXISTS (
      SELECT 1 FROM staging.stg_products_curated s
      WHERE s.batch_id = %(batch_id)s
        AND d.product_nk = s.product_nk
        AND d.source_system = s.source_system
        AND s.category = d.category
        AND s.subcategory IS NOT DISTINCT FROM d.subcategory
        AND s.likes_count = d.likes_count
        AND s.discount = d.discount
        AND s.raw_price = d.raw_price
  );
