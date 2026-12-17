WITH windowed_orders AS (
    SELECT 'full_history'::text AS evaluation_window, f.*
    FROM {{ ref('fact_orders') }} f
    UNION ALL
    SELECT 'train_early'::text AS evaluation_window, f.*
    FROM {{ ref('fact_orders') }} f
    WHERE f.order_purchase_timestamp < TIMESTAMP '2018-01-01 00:00:00'
    UNION ALL
    SELECT 'eval_later'::text AS evaluation_window, f.*
    FROM {{ ref('fact_orders') }} f
    WHERE f.order_purchase_timestamp >= TIMESTAMP '2018-01-01 00:00:00'
),
window_exclusions AS (
    SELECT
        evaluation_window,
        COUNT(*) FILTER (WHERE has_delivery_dates AND is_multi_seller) AS excluded_multi_seller_orders,
        COUNT(*) FILTER (WHERE order_status = 'delivered' AND NOT has_delivery_dates) AS excluded_missing_dates_orders,
        COUNT(*) FILTER (WHERE is_open_overdue) AS open_overdue_orders,
        COUNT(*) FILTER (WHERE is_route_eligible) AS total_eligible_orders,
        COUNT(*) FILTER (WHERE is_route_eligible AND is_late_delivery) AS total_eligible_late_orders
    FROM windowed_orders
    GROUP BY evaluation_window
),
route_agg AS (
    SELECT
        w.evaluation_window,
        w.seller_state,
        w.customer_state,
        CONCAT(w.seller_state, ' -> ', w.customer_state) AS route_name,
        COUNT(*) AS delivered_orders,
        COUNT(*) FILTER (WHERE w.is_late_delivery) AS late_orders,
        COUNT(*) FILTER (WHERE w.is_late_seller_handover IS TRUE) AS late_handover_orders,
        ROUND(AVG(w.transit_days)::numeric, 2) AS avg_transit_days,
        COUNT(*) FILTER (WHERE w.is_late_delivery AND w.avg_review_score IS NOT NULL) AS late_reviewed_orders,
        COUNT(*) FILTER (WHERE NOT w.is_late_delivery AND w.avg_review_score IS NOT NULL) AS ontime_reviewed_orders,
        ROUND(AVG(w.avg_review_score) FILTER (WHERE w.is_late_delivery)::numeric, 4) AS avg_review_score_late,
        ROUND(AVG(w.avg_review_score) FILTER (WHERE NOT w.is_late_delivery)::numeric, 4) AS avg_review_score_ontime
    FROM windowed_orders w
    WHERE w.is_route_eligible = TRUE
    GROUP BY w.evaluation_window, w.seller_state, w.customer_state
),
scored AS (
    SELECT
        r.*,
        we.excluded_multi_seller_orders,
        we.excluded_missing_dates_orders,
        we.open_overdue_orders,
        ROUND(
            (r.late_orders::numeric / NULLIF(r.delivered_orders, 0)),
            6
        ) AS late_rate,
        ROUND(
            (r.late_handover_orders::numeric / NULLIF(r.delivered_orders, 0)),
            6
        ) AS late_handover_rate,
        ROUND(
            (we.total_eligible_late_orders::numeric / NULLIF(we.total_eligible_orders, 0)),
            6
        ) AS overall_late_rate,
        ROUND(
            (r.late_orders::numeric - (r.delivered_orders::numeric * (we.total_eligible_late_orders::numeric / NULLIF(we.total_eligible_orders, 0)))),
            4
        ) AS excess_late_orders,
        ROUND(
            COALESCE(r.avg_review_score_ontime - r.avg_review_score_late, 0),
            4
        ) AS review_penalty,
        (
            r.delivered_orders >= 50
            AND r.late_reviewed_orders >= 10
            AND r.ontime_reviewed_orders >= 10
        ) AS meets_min_threshold,
        (
            r.delivered_orders >= 30
            AND r.late_reviewed_orders >= 5
            AND r.ontime_reviewed_orders >= 5
        ) AS meets_relaxed_threshold,
        (
            r.delivered_orders >= 100
            AND r.late_reviewed_orders >= 20
            AND r.ontime_reviewed_orders >= 20
        ) AS meets_strict_threshold
    FROM route_agg r
    JOIN window_exclusions we
        ON we.evaluation_window = r.evaluation_window
)
SELECT
    evaluation_window,
    seller_state,
    customer_state,
    route_name,
    delivered_orders,
    late_orders,
    late_rate,
    overall_late_rate,
    excess_late_orders,
    late_handover_orders,
    late_handover_rate,
    avg_transit_days,
    late_reviewed_orders,
    ontime_reviewed_orders,
    avg_review_score_late,
    avg_review_score_ontime,
    review_penalty,
    ROUND(
        (GREATEST(excess_late_orders, 0) * GREATEST(review_penalty, 0))::numeric,
        4
    ) AS priority_score,
    meets_min_threshold,
    meets_relaxed_threshold,
    meets_strict_threshold,
    CASE
        WHEN meets_min_threshold THEN
            DENSE_RANK() OVER (
                PARTITION BY evaluation_window, meets_min_threshold
                ORDER BY (GREATEST(excess_late_orders, 0) * GREATEST(review_penalty, 0)) DESC, late_orders DESC
            )
        ELSE NULL
    END AS priority_rank,
    CASE
        WHEN meets_min_threshold THEN
            DENSE_RANK() OVER (
                PARTITION BY evaluation_window, meets_min_threshold
                ORDER BY late_orders DESC, delivered_orders DESC
            )
        ELSE NULL
    END AS baseline_late_count_rank,
    excluded_multi_seller_orders,
    excluded_missing_dates_orders,
    open_overdue_orders
FROM scored
