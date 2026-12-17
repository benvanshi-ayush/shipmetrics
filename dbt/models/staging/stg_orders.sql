WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.order_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'orders') }} r
    LEFT JOIN {{ source('audit', 'quarantine_records') }} q
        ON q.batch_id = r._batch_id
       AND q.table_name = 'orders'
       AND q.record_position = r._record_position
    WHERE q.quarantine_id IS NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(order_id) AS order_id,
    TRIM(customer_id) AS customer_id,
    LOWER(TRIM(order_status)) AS order_status,
    NULLIF(TRIM(order_purchase_timestamp), '')::timestamp AS order_purchase_timestamp,
    NULLIF(TRIM(order_approved_at), '')::timestamp AS order_approved_at,
    NULLIF(TRIM(order_delivered_carrier_date), '')::timestamp AS order_delivered_carrier_date,
    NULLIF(TRIM(order_delivered_customer_date), '')::timestamp AS order_delivered_customer_date,
    NULLIF(TRIM(order_estimated_delivery_date), '')::timestamp AS order_estimated_delivery_date,
    _batch_id AS last_batch_id,
    _loaded_at AS last_loaded_at
FROM filtered
WHERE rn = 1
