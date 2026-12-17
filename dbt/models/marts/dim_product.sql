SELECT
    p.product_id,
    COALESCE(p.product_category_name, 'uncategorized') AS product_category_portuguese,
    COALESCE(ct.product_category_name_english, p.product_category_name, 'uncategorized') AS product_category_english,
    (p.product_category_name IS NOT NULL AND ct.product_category_name_english IS NULL) AS is_missing_translation,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm
FROM {{ ref('stg_products') }} p
LEFT JOIN {{ ref('stg_category_translation') }} ct
    ON ct.product_category_name = p.product_category_name
