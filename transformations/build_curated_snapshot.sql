-- Full OLTP snapshot → curated staging for one DAG batch (SCD input).
-- category_avg_price computed over the full in-scope catalog (not incremental-only).
-- Caller must DELETE ... batch_id first (see transformations/apply_snapshot.py).
INSERT INTO staging.stg_products_curated (
    product_nk,
    category,
    subcategory,
    likes_count,
    discount,
    raw_price,
    category_avg_price,
    source_system,
    batch_id,
    extracted_at
)
SELECT
    u.product_nk,
    u.category,
    u.subcategory,
    u.likes_count,
    u.discount,
    u.raw_price,
    ROUND(AVG(u.raw_price) OVER (PARTITION BY u.category), 2) AS category_avg_price,
    u.source_system,
    %(batch_id)s,
    now()
FROM (
    SELECT id AS product_nk, category, subcategory, likes_count, discount, raw_price,
           'accessories'::text AS source_system
    FROM oltp.accessories
    UNION ALL
    SELECT id, category, subcategory, likes_count, discount, raw_price,
           'jewelry'::text
    FROM oltp.jewelry
    UNION ALL
    SELECT id, category, subcategory, likes_count, discount, raw_price,
           'shoes'::text
    FROM oltp.shoes
) AS u;
