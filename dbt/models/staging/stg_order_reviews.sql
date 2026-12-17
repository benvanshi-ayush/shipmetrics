WITH filtered AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (
            PARTITION BY r.review_id, r.order_id
            ORDER BY r._batch_id DESC, r._loaded_at DESC, r._record_position DESC
        ) AS rn
    FROM {{ source('raw', 'order_reviews') }} r
    LEFT JOIN {{ source('audit', 'quarantine_records') }} q
        ON q.batch_id = r._batch_id
       AND q.table_name = 'order_reviews'
       AND q.record_position = r._record_position
    WHERE q.quarantine_id IS NULL
    {% if var('as_of_batch', '') != '' %}
      AND r._batch_id <= '{{ var("as_of_batch") }}'
    {% endif %}
)
SELECT
    TRIM(review_id) AS review_id,
    TRIM(order_id) AS order_id,
    TRIM(review_score)::integer AS review_score,
    NULLIF(TRIM(review_comment_title), '') AS review_comment_title,
    NULLIF(TRIM(review_comment_message), '') AS review_comment_message,
    NULLIF(TRIM(review_creation_date), '')::timestamp AS review_creation_date,
    NULLIF(TRIM(review_answer_timestamp), '')::timestamp AS review_answer_timestamp,
    _batch_id AS last_batch_id
FROM filtered
WHERE rn = 1
