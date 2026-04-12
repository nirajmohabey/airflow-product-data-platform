-- Natural key for SCD2 is (product_nk, source_system): same numeric id can exist in multiple OLTP feeds.
UPDATE dwh.dim_product d
SET
    effective_end_date = CURRENT_DATE,
    is_current = FALSE,
    updated_at = now()
FROM staging.stg_products_curated s
WHERE s.batch_id = %(batch_id)s
  AND d.product_nk = s.product_nk
  AND d.source_system = s.source_system
  AND d.is_current = TRUE
  AND (
      d.category IS DISTINCT FROM s.category
      OR d.subcategory IS DISTINCT FROM s.subcategory
      OR d.likes_count IS DISTINCT FROM s.likes_count
      OR d.discount IS DISTINCT FROM s.discount
      OR d.raw_price IS DISTINCT FROM s.raw_price
      OR d.category_avg_price IS DISTINCT FROM s.category_avg_price
  );
