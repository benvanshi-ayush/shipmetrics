WITH batch_cutoff AS (
    SELECT COALESCE(MAX(batch_end)::date, DATE '2018-10-31') AS as_of_date
    FROM {{ source('audit', 'audit_batches') }}
    WHERE status = 'succeeded'
    {% if var('as_of_batch', '') != '' %}
      AND batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
),
items_agg AS (
    SELECT
        order_id,
        COUNT(*) AS item_count,
        COUNT(DISTINCT seller_id) AS seller_count,
        (COUNT(DISTINCT seller_id) > 1) AS is_multi_seller,
        CASE WHEN COUNT(DISTINCT seller_id) = 1 THEN MIN(seller_id) ELSE NULL END AS single_seller_id,
        SUM(price)::numeric(12, 2) AS items_price_total,
        SUM(freight_value)::numeric(12, 2) AS freight_total,
        MIN(shipping_limit_date) AS min_shipping_limit_date
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),
payment_by_type AS (
    SELECT
        order_id,
        payment_type,
        SUM(payment_value) AS type_value,
        COUNT(*) AS type_cnt
    FROM {{ ref('stg_order_payments') }}
    GROUP BY order_id, payment_type
),
payments_agg AS (
    SELECT
        order_id,
        SUM(type_cnt)::integer AS payment_count,
        SUM(type_value)::numeric(12, 2) AS payment_total,
        (ARRAY_AGG(payment_type ORDER BY type_value DESC, payment_type ASC))[1] AS primary_payment_type
    FROM payment_by_type
    GROUP BY order_id
),
reviews_agg AS (
    SELECT
        order_id,
        COUNT(*)::integer AS review_count,
        AVG(review_score)::numeric(5, 3) AS avg_review_score,
        MIN(review_score) AS min_review_score,
        (ARRAY_AGG(review_score ORDER BY review_creation_date DESC NULLS LAST, review_id DESC))[1] AS latest_review_score
    FROM {{ ref('stg_order_reviews') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    c.customer_state,
    ia.single_seller_id AS seller_id,
    s.seller_state,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_purchase_timestamp::date AS purchase_date,
    TO_CHAR(o.order_purchase_timestamp, 'YYYY-MM') AS purchase_month,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    COALESCE(ia.item_count, 0) AS item_count,
    COALESCE(ia.seller_count, 0) AS seller_count,
    COALESCE(ia.is_multi_seller, FALSE) AS is_multi_seller,
    COALESCE(ia.items_price_total, 0)::numeric(12, 2) AS items_price_total,
    COALESCE(ia.freight_total, 0)::numeric(12, 2) AS freight_total,
    ia.min_shipping_limit_date,
    COALESCE(pa.payment_count, 0) AS payment_count,
    COALESCE(pa.payment_total, 0)::numeric(12, 2) AS payment_total,
    pa.primary_payment_type,
    COALESCE(ra.review_count, 0) AS review_count,
    ra.avg_review_score,
    ra.min_review_score,
    ra.latest_review_score,
    (
        o.order_status = 'delivered'
        AND o.order_delivered_customer_date IS NOT NULL
        AND o.order_estimated_delivery_date IS NOT NULL
    ) AS has_delivery_dates,
    (
        o.order_status = 'delivered'
        AND o.order_delivered_customer_date IS NOT NULL
        AND o.order_estimated_delivery_date IS NOT NULL
        AND o.order_delivered_customer_date::date > o.order_estimated_delivery_date::date
    ) AS is_late_delivery,
    CASE
        WHEN o.order_delivered_carrier_date IS NOT NULL
         AND ia.min_shipping_limit_date IS NOT NULL
        THEN (o.order_delivered_carrier_date > ia.min_shipping_limit_date)
        ELSE NULL
    END AS is_late_seller_handover,
    CASE
        WHEN o.order_delivered_customer_date IS NOT NULL
         AND o.order_delivered_carrier_date IS NOT NULL
        THEN ROUND(
            (EXTRACT(EPOCH FROM (o.order_delivered_customer_date - o.order_delivered_carrier_date)) / 86400.0)::numeric,
            3
        )
        ELSE NULL
    END AS transit_days,
    (
        o.order_status = 'delivered'
        AND o.order_delivered_customer_date IS NOT NULL
        AND o.order_estimated_delivery_date IS NOT NULL
        AND COALESCE(ia.seller_count, 0) = 1
        AND s.seller_state IS NOT NULL
        AND c.customer_state IS NOT NULL
    ) AS is_route_eligible,
    (
        o.order_status NOT IN ('delivered', 'canceled', 'unavailable')
        AND o.order_estimated_delivery_date IS NOT NULL
        AND o.order_estimated_delivery_date::date < bc.as_of_date
    ) AS is_open_overdue,
    bc.as_of_date AS cutoff_date,
    o.last_batch_id
FROM {{ ref('stg_orders') }} o
CROSS JOIN batch_cutoff bc
LEFT JOIN {{ ref('dim_customer') }} c
    ON c.customer_id = o.customer_id
LEFT JOIN items_agg ia
    ON ia.order_id = o.order_id
LEFT JOIN {{ ref('dim_seller') }} s
    ON s.seller_id = ia.single_seller_id
LEFT JOIN payments_agg pa
    ON pa.order_id = o.order_id
LEFT JOIN reviews_agg ra
    ON ra.order_id = o.order_id
