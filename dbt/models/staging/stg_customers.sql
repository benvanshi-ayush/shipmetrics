WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.customer_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'customers') }} r
    WHERE NULLIF(TRIM(r.customer_id), '') IS NOT NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(customer_id) AS customer_id,
    TRIM(customer_unique_id) AS customer_unique_id,
    LPAD(TRIM(customer_zip_code_prefix), 5, '0') AS customer_zip_code_prefix,
    LOWER(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
