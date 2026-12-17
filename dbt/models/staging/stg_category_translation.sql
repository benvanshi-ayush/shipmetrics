WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.product_category_name
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'category_translation') }} r
    WHERE NULLIF(TRIM(r.product_category_name), '') IS NOT NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    LOWER(TRIM(product_category_name)) AS product_category_name,
    LOWER(TRIM(product_category_name_english)) AS product_category_name_english
FROM filtered
WHERE rn = 1
