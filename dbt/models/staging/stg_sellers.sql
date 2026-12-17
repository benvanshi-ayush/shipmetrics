WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.seller_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'sellers') }} r
    WHERE NULLIF(TRIM(r.seller_id), '') IS NOT NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(seller_id) AS seller_id,
    LPAD(TRIM(seller_zip_code_prefix), 5, '0') AS seller_zip_code_prefix,
    LOWER(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
