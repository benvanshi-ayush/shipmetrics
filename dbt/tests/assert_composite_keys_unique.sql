-- Checks composite primary keys in fact_order_items, stg_order_payments, stg_order_reviews, and mart_route_priority.
SELECT 'fact_order_items' AS model_name, order_id || ':' || order_item_id AS dup_key
FROM {{ ref('fact_order_items') }}
GROUP BY order_id, order_item_id
HAVING COUNT(*) > 1

UNION ALL

SELECT 'stg_order_payments' AS model_name, order_id || ':' || payment_sequential AS dup_key
FROM {{ ref('stg_order_payments') }}
GROUP BY order_id, payment_sequential
HAVING COUNT(*) > 1

UNION ALL

SELECT 'stg_order_reviews' AS model_name, review_id || ':' || order_id AS dup_key
FROM {{ ref('stg_order_reviews') }}
GROUP BY review_id, order_id
HAVING COUNT(*) > 1

UNION ALL

SELECT 'mart_route_priority' AS model_name, evaluation_window || ':' || seller_state || '->' || customer_state AS dup_key
FROM {{ ref('mart_route_priority') }}
GROUP BY evaluation_window, seller_state, customer_state
HAVING COUNT(*) > 1
