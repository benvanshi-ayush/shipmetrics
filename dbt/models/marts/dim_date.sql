WITH date_bounds AS (
    SELECT
        LEAST(
            COALESCE(MIN(order_purchase_timestamp)::date, DATE '2016-09-01'),
            DATE '2016-09-01'
        ) AS min_date,
        GREATEST(
            COALESCE(MAX(order_estimated_delivery_date)::date, DATE '2018-12-31'),
            DATE '2018-12-31'
        ) AS max_date
    FROM {{ ref('stg_orders') }}
),
series AS (
    SELECT generate_series(min_date, max_date, INTERVAL '1 day')::date AS date_day
    FROM date_bounds
)
SELECT
    date_day,
    EXTRACT(YEAR FROM date_day)::integer AS year_num,
    EXTRACT(QUARTER FROM date_day)::integer AS quarter_num,
    EXTRACT(MONTH FROM date_day)::integer AS month_num,
    TO_CHAR(date_day, 'YYYY-MM') AS year_month,
    EXTRACT(DAY FROM date_day)::integer AS day_of_month,
    EXTRACT(ISODOW FROM date_day)::integer AS iso_day_of_week,
    TO_CHAR(date_day, 'Dy') AS day_name_short,
    EXTRACT(ISODOW FROM date_day) IN (6, 7) AS is_weekend
FROM series
