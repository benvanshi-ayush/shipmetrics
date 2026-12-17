SELECT
    s.seller_id,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    g.latitude AS seller_latitude,
    g.longitude AS seller_longitude
FROM {{ ref('stg_sellers') }} s
LEFT JOIN {{ ref('stg_geolocation') }} g
    ON g.zip_code_prefix = s.seller_zip_code_prefix
