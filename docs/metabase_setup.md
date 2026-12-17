# Metabase Dashboard Setup Guide (Phase 8)

Metabase runs via the optional `ui` Docker Compose profile to conserve laptop RAM:
```powershell
docker compose --profile ui up -d metabase
```
Open `http://localhost:3000` (or `${METABASE_PORT}`).

## 1. Connect Using the Least-Privilege Read-Only User (`N6`)
- **Database type:** PostgreSQL
- **Host:** `postgres`
- **Port:** `5432`
- **Database name:** `shipmetrics` (or `${POSTGRES_DB}`)
- **Username:** `metabase_ro` (from `.env`: `METABASE_RO_USER`)
- **Password:** value of `METABASE_RO_PASSWORD` in `.env`

`metabase_ro` has `SELECT` privileges on `marts.*` and `audit.*` only, and is blocked from reading `raw.*` or mutating tables.

## 2. Recommended Dashboard Cards (SQL)

### Card 1: Top Priority Routes (Problem Routes to Improve First)
```sql
SELECT
    priority_rank,
    route_name,
    delivered_orders,
    late_orders,
    ROUND(late_rate * 100, 2) AS late_rate_pct,
    ROUND(excess_late_orders, 1) AS excess_late_orders,
    avg_review_score_ontime,
    avg_review_score_late,
    review_penalty,
    priority_score,
    baseline_late_count_rank
FROM marts.mart_route_priority
WHERE evaluation_window = 'full_history'
  AND meets_min_threshold = TRUE
ORDER BY priority_rank
LIMIT 15;
```

### Card 2: Monthly Order Volume & Late Delivery Trend
```sql
SELECT
    purchase_month,
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (WHERE has_delivery_dates) AS delivered_orders,
    COUNT(*) FILTER (WHERE is_late_delivery) AS late_orders,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE is_late_delivery)
        / NULLIF(COUNT(*) FILTER (WHERE has_delivery_dates), 0),
        2
    ) AS late_rate_pct
FROM marts.fact_orders
GROUP BY purchase_month
ORDER BY purchase_month;
```

### Card 3: Data Freshness & Pipeline Health
```sql
SELECT
    batch_id,
    batch_status,
    total_rows_loaded,
    task_runs_count,
    failed_runs_count,
    quarantined_rows_count,
    warning_types_count,
    total_duration_seconds,
    last_run_finished_at
FROM marts.mart_pipeline_health
ORDER BY batch_id DESC;
```

### Card 4: Excluded Multi-Seller & Open Overdue Orders
```sql
SELECT
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (WHERE has_delivery_dates AND is_multi_seller) AS excluded_multi_seller_delivered,
    COUNT(*) FILTER (WHERE is_open_overdue) AS open_overdue_orders,
    COUNT(*) FILTER (WHERE is_route_eligible) AS route_eligible_delivered
FROM marts.fact_orders;
```

### Card 5: Open Overdue Orders Detail
```sql
SELECT
    order_id,
    order_status,
    seller_state,
    customer_state,
    order_purchase_timestamp,
    order_estimated_delivery_date,
    days_past_estimated,
    payment_total
FROM marts.mart_open_overdue_orders
ORDER BY days_past_estimated DESC
LIMIT 50;
```
