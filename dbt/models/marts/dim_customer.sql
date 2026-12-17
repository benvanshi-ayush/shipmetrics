SELECT
    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    g.latitude AS customer_latitude,
    g.longitude AS customer_longitude
FROM {{ ref('stg_customers') }} c
LEFT JOIN {{ ref('stg_geolocation') }} g
    ON g.zip_code_prefix = c.customer_zip_code_prefix
