WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.product_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'products') }} r
    WHERE NULLIF(TRIM(r.product_id), '') IS NOT NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(product_id) AS product_id,
    NULLIF(LOWER(TRIM(product_category_name)), '') AS product_category_name,
    NULLIF(TRIM(product_name_lenght), '')::numeric::integer AS product_name_length,
    NULLIF(TRIM(product_description_lenght), '')::numeric::integer AS product_description_length,
    NULLIF(TRIM(product_photos_qty), '')::numeric::integer AS product_photos_qty,
    NULLIF(TRIM(product_weight_g), '')::numeric(10, 2) AS product_weight_g,
    NULLIF(TRIM(product_length_cm), '')::numeric(10, 2) AS product_length_cm,
    NULLIF(TRIM(product_height_cm), '')::numeric(10, 2) AS product_height_cm,
    NULLIF(TRIM(product_width_cm), '')::numeric(10, 2) AS product_width_cm,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
