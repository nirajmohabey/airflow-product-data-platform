-- The source and curated primary keys make this a one-to-one comparison.
-- Equal row counts alone cannot distinguish a missing key from a substituted one.
WITH source_keys AS (
    SELECT id AS product_nk, 'accessories' AS source_system FROM oltp.accessories
    UNION ALL
    SELECT id, 'jewelry' FROM oltp.jewelry
    UNION ALL
    SELECT id, 'shoes' FROM oltp.shoes
), snapshot_keys AS (
    SELECT product_nk, source_system
    FROM staging.stg_products_curated
    WHERE batch_id = %(batch_id)s
)
SELECT COUNT(s.product_nk) AS curated_count,
       COUNT(o.product_nk) AS expected,
       COUNT(*) FILTER (WHERE s.product_nk IS NULL OR o.product_nk IS NULL) AS mismatched_keys
FROM source_keys o
FULL JOIN snapshot_keys s USING (product_nk, source_system);
