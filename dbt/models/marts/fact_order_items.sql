SELECT
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    f.customer_id,
    s.seller_state,
    f.customer_state,
    f.order_status,
    f.order_purchase_timestamp,
    f.purchase_date,
    i.shipping_limit_date,
    i.price,
    i.freight_value,
    (i.price + i.freight_value)::numeric(10, 2) AS total_item_value,
    (f.order_delivered_carrier_date IS NOT NULL AND f.order_delivered_carrier_date > i.shipping_limit_date) AS is_late_seller_handover,
    f.is_late_delivery,
    f.is_multi_seller
FROM {{ ref('stg_order_items') }} i
INNER JOIN {{ ref('fact_orders') }} f
    ON f.order_id = i.order_id
LEFT JOIN {{ ref('dim_seller') }} s
    ON s.seller_id = i.seller_id
