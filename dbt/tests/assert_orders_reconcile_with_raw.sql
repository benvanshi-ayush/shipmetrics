-- Reconciles distinct orders in fact_orders + distinct orders only ever quarantined against raw.orders.
WITH raw_orders AS (
    SELECT COUNT(DISTINCT TRIM(order_id)) AS cnt
    FROM {{ source('raw', 'orders') }}
    WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
    {% if var('as_of_batch', '') != '' %}
      AND _batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
),
fact_cnt AS (
    SELECT COUNT(*) AS cnt
    FROM {{ ref('fact_orders') }}
),
quarantined_only AS (
    SELECT COUNT(DISTINCT q.business_key) AS cnt
    FROM {{ source('audit', 'quarantine_records') }} q
    WHERE q.table_name = 'orders'
      AND q.business_key <> 'UNKNOWN'
    {% if var('as_of_batch', '') != '' %}
      AND q.batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
      AND NOT EXISTS (
          SELECT 1
          FROM {{ ref('fact_orders') }} f
          WHERE f.order_id = q.business_key
      )
)
SELECT
    raw_orders.cnt AS raw_distinct_orders,
    fact_cnt.cnt AS fact_orders_count,
    quarantined_only.cnt AS quarantined_only_orders
FROM raw_orders, fact_cnt, quarantined_only
WHERE raw_orders.cnt <> (fact_cnt.cnt + quarantined_only.cnt)
