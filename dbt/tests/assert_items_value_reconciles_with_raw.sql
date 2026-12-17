-- Reconciles item value in fact_order_items + items belonging to quarantined orders against stg_order_items.
WITH stg_totals AS (
    SELECT COALESCE(SUM(price + freight_value), 0) AS total_val
    FROM {{ ref('stg_order_items') }}
),
fact_totals AS (
    SELECT COALESCE(SUM(total_item_value), 0) AS total_val
    FROM {{ ref('fact_order_items') }}
),
excluded_order_items AS (
    SELECT COALESCE(SUM(i.price + i.freight_value), 0) AS total_val
    FROM {{ ref('stg_order_items') }} i
    LEFT JOIN {{ ref('fact_orders') }} f ON f.order_id = i.order_id
    WHERE f.order_id IS NULL
)
SELECT
    stg_totals.total_val AS stg_total_val,
    fact_totals.total_val AS fact_total_val,
    excluded_order_items.total_val AS excluded_quarantined_order_val
FROM stg_totals, fact_totals, excluded_order_items
WHERE stg_totals.total_val <> (fact_totals.total_val + excluded_order_items.total_val)
