INSERT INTO dwh.dim_product (
    product_nk,
    category,
    subcategory,
    likes_count,
    discount,
    raw_price,
    category_avg_price,
    source_system,
    effective_start_date,
    effective_end_date,
    is_current,
    row_hash
)
SELECT
    s.product_nk,
    s.category,
    s.subcategory,
    s.likes_count,
    s.discount,
    s.raw_price,
    s.category_avg_price,
    s.source_system,
    CURRENT_DATE,
    DATE '9999-12-31',
    TRUE,
    md5(
        concat_ws(
            '|',
            s.product_nk::text,
            s.category,
            coalesce(s.subcategory, ''),
            s.likes_count::text,
            s.discount::text,
            s.raw_price::text,
            s.category_avg_price::text,
            s.source_system
        )
    )
FROM staging.stg_products_curated s
WHERE s.batch_id = %(batch_id)s
  AND NOT EXISTS (
      SELECT 1
      FROM dwh.dim_product d
      WHERE d.product_nk = s.product_nk
        AND d.source_system = s.source_system
        AND d.is_current = TRUE
  );
