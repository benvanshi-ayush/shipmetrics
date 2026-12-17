-- Ensures joining items/payments/reviews in fact_orders did not inflate items_price_total.
WITH item_sum AS (
    SELECT COALESCE(SUM(total_item_value), 0) AS total_val
    FROM {{ ref('fact_order_items') }}
),
order_sum AS (
    SELECT COALESCE(SUM(items_price_total + freight_total), 0) AS total_val
    FROM {{ ref('fact_orders') }}
)
SELECT
    item_sum.total_val AS item_level_total,
    order_sum.total_val AS order_level_total
FROM item_sum, order_sum
WHERE item_sum.total_val <> order_sum.total_val
