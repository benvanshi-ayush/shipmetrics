SELECT
    order_id,
    customer_id,
    seller_id,
    seller_state,
    customer_state,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_estimated_delivery_date,
    cutoff_date,
    (cutoff_date - order_estimated_delivery_date::date) AS days_past_estimated,
    items_price_total,
    freight_total,
    payment_total,
    is_multi_seller
FROM {{ ref('fact_orders') }}
WHERE is_open_overdue = TRUE
