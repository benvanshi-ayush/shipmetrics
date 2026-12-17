WITH latest_batch AS (
    SELECT MAX(_batch_id) AS batch_id
    FROM {{ source('raw', 'geolocation') }}
    {% if var('as_of_batch', '') != '' %}
    WHERE _batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    LPAD(TRIM(g.geolocation_zip_code_prefix), 5, '0') AS zip_code_prefix,
    AVG(TRIM(g.geolocation_lat)::numeric(12, 8))::numeric(10, 6) AS latitude,
    AVG(TRIM(g.geolocation_lng)::numeric(12, 8))::numeric(10, 6) AS longitude,
    MIN(LOWER(TRIM(g.geolocation_city))) AS city,
    MIN(UPPER(TRIM(g.geolocation_state))) AS state
FROM {{ source('raw', 'geolocation') }} g
JOIN latest_batch lb ON g._batch_id = lb.batch_id
GROUP BY LPAD(TRIM(g.geolocation_zip_code_prefix), 5, '0')
