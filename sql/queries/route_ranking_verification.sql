-- Phase 8 Gate: Manual SQL Verification of Top 3 Problem Routes
-- Compares marts.mart_route_priority directly against raw.* + audit.quarantine_records

BEGIN;
SET LOCAL enable_nestloop = off;

CREATE TEMP TABLE tmp_top3_routes ON COMMIT DROP AS
SELECT route_name, seller_state, customer_state
FROM marts.mart_route_priority
WHERE evaluation_window = 'full_history'
  AND meets_min_threshold = TRUE
ORDER BY priority_rank
LIMIT 3;

WITH valid_orders AS (
    SELECT
        TRIM(order_id) AS order_id,
        TRIM(customer_id) AS customer_id,
        LOWER(TRIM(order_status)) AS order_status,
        NULLIF(TRIM(order_delivered_customer_date), '')::timestamp AS delivered_ts,
        NULLIF(TRIM(order_estimated_delivery_date), '')::timestamp AS estimated_ts
    FROM (
        SELECT
            r.*,
            ROW_NUMBER() OVER (
                PARTITION BY r.order_id
                ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
            ) AS rn
        FROM raw.orders r
        LEFT JOIN audit.quarantine_records q
            ON q.batch_id = r._batch_id
           AND q.table_name = 'orders'
           AND q.record_position = r._record_position
        WHERE q.quarantine_id IS NULL
    ) sub
    WHERE rn = 1
),
valid_items AS (
    SELECT
        TRIM(order_id) AS order_id,
        TRIM(seller_id) AS seller_id
    FROM (
        SELECT
            r.*,
            ROW_NUMBER() OVER (
                PARTITION BY r.order_id, r.order_item_id
                ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
            ) AS rn
        FROM raw.order_items r
        LEFT JOIN audit.quarantine_records q
            ON q.batch_id = r._batch_id
           AND q.table_name = 'order_items'
           AND q.record_position = r._record_position
        WHERE q.quarantine_id IS NULL
    ) sub
    WHERE rn = 1
),
order_seller AS (
    SELECT
        order_id,
        COUNT(DISTINCT seller_id) AS seller_cnt,
        MIN(seller_id) AS seller_id
    FROM valid_items
    GROUP BY order_id
),
valid_customers AS (
    SELECT DISTINCT ON (customer_id)
        TRIM(customer_id) AS customer_id,
        UPPER(TRIM(customer_state)) AS customer_state
    FROM raw.customers
    ORDER BY customer_id, _batch_id DESC, _loaded_at DESC, _record_position DESC
),
valid_sellers AS (
    SELECT DISTINCT ON (seller_id)
        TRIM(seller_id) AS seller_id,
        UPPER(TRIM(seller_state)) AS seller_state
    FROM raw.sellers
    ORDER BY seller_id, _batch_id DESC, _loaded_at DESC, _record_position DESC
),
valid_reviews AS (
    SELECT
        TRIM(order_id) AS order_id,
        AVG(TRIM(review_score)::numeric) AS avg_score
    FROM (
        SELECT
            r.*,
            ROW_NUMBER() OVER (
                PARTITION BY r.review_id, r.order_id
                ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
            ) AS rn
        FROM raw.order_reviews r
        LEFT JOIN audit.quarantine_records q
            ON q.batch_id = r._batch_id
           AND q.table_name = 'order_reviews'
           AND q.record_position = r._record_position
        WHERE q.quarantine_id IS NULL
    ) sub
    WHERE rn = 1
    GROUP BY TRIM(order_id)
),
eligible AS (
    SELECT
        o.order_id,
        s.seller_state,
        c.customer_state,
        (o.delivered_ts::date > o.estimated_ts::date) AS is_late,
        r.avg_score
    FROM valid_orders o
    JOIN order_seller os ON os.order_id = o.order_id AND os.seller_cnt = 1
    JOIN valid_sellers s ON s.seller_id = os.seller_id
    JOIN valid_customers c ON c.customer_id = o.customer_id
    LEFT JOIN valid_reviews r ON r.order_id = o.order_id
    WHERE o.order_status = 'delivered'
      AND o.delivered_ts IS NOT NULL
      AND o.estimated_ts IS NOT NULL
),
overall AS (
    SELECT AVG(CASE WHEN is_late THEN 1.0 ELSE 0.0 END) AS overall_late_rate
    FROM eligible
),
hand_calc AS (
    SELECT
        CONCAT(e.seller_state, ' -> ', e.customer_state) AS route_name,
        COUNT(*) AS delivered_orders,
        COUNT(*) FILTER (WHERE e.is_late) AS late_orders,
        ROUND(
            (COUNT(*) FILTER (WHERE e.is_late) - COUNT(*) * MAX(ov.overall_late_rate))::numeric,
            4
        ) AS hand_excess_late,
        ROUND(
            (AVG(e.avg_score) FILTER (WHERE NOT e.is_late) - AVG(e.avg_score) FILTER (WHERE e.is_late))::numeric,
            4
        ) AS hand_review_penalty
    FROM eligible e
    CROSS JOIN overall ov
    JOIN tmp_top3_routes t
      ON t.seller_state = e.seller_state AND t.customer_state = e.customer_state
    GROUP BY e.seller_state, e.customer_state
)
SELECT
    m.priority_rank,
    m.route_name,
    m.delivered_orders AS mart_delivered,
    h.delivered_orders AS hand_delivered,
    m.late_orders AS mart_late,
    h.late_orders AS hand_late,
    m.excess_late_orders AS mart_excess_late,
    h.hand_excess_late,
    m.review_penalty AS mart_review_penalty,
    h.hand_review_penalty,
    m.priority_score AS mart_priority_score,
    ROUND((GREATEST(h.hand_excess_late, 0) * GREATEST(h.hand_review_penalty, 0))::numeric, 4) AS hand_priority_score
FROM marts.mart_route_priority m
JOIN hand_calc h ON h.route_name = m.route_name
WHERE m.evaluation_window = 'full_history'
  AND m.meets_min_threshold = TRUE
ORDER BY m.priority_rank;

COMMIT;
