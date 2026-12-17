WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.order_id, r.order_item_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'order_items') }} r
    LEFT JOIN {{ source('audit', 'quarantine_records') }} q
        ON q.batch_id = r._batch_id
       AND q.table_name = 'order_items'
       AND q.record_position = r._record_position
    WHERE q.quarantine_id IS NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(order_id) AS order_id,
    TRIM(order_item_id)::integer AS order_item_id,
    TRIM(product_id) AS product_id,
    TRIM(seller_id) AS seller_id,
    NULLIF(TRIM(shipping_limit_date), '')::timestamp AS shipping_limit_date,
    TRIM(price)::numeric(10, 2) AS price,
    TRIM(freight_value)::numeric(10, 2) AS freight_value,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
