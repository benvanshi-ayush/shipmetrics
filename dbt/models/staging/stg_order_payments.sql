WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.order_id, r.payment_sequential
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'order_payments') }} r
    LEFT JOIN {{ source('audit', 'quarantine_records') }} q
        ON q.batch_id = r._batch_id
       AND q.table_name = 'order_payments'
       AND q.record_position = r._record_position
    WHERE q.quarantine_id IS NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(order_id) AS order_id,
    TRIM(payment_sequential)::integer AS payment_sequential,
    LOWER(TRIM(payment_type)) AS payment_type,
    TRIM(payment_installments)::integer AS payment_installments,
    TRIM(payment_value)::numeric(10, 2) AS payment_value,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
