WITH runs_agg AS (
    SELECT
        batch_id,
        COUNT(*) AS task_runs_count,
        COUNT(*) FILTER (WHERE status = 'failed') AS failed_runs_count,
        SUM(rows_read) AS total_rows_read,
        SUM(rows_loaded) AS total_rows_loaded,
        ROUND(SUM(COALESCE(duration_seconds, 0))::numeric, 3) AS total_duration_seconds,
        MAX(finished_at) AS last_run_finished_at
    FROM {{ source('audit', 'audit_pipeline_runs') }}
    WHERE batch_id IS NOT NULL
    GROUP BY batch_id
),
q_agg AS (
    SELECT
        batch_id,
        COUNT(*) AS quarantined_rows_count
    FROM {{ source('audit', 'quarantine_records') }}
    GROUP BY batch_id
),
w_agg AS (
    SELECT
        batch_id,
        COUNT(*) AS warning_types_count,
        SUM(affected_rows) AS warning_affected_rows
    FROM {{ source('audit', 'data_warnings') }}
    GROUP BY batch_id
)
SELECT
    b.batch_id,
    b.batch_end,
    b.status AS batch_status,
    b.total_rows_loaded,
    b.loaded_at,
    b.updated_at,
    COALESCE(r.task_runs_count, 0) AS task_runs_count,
    COALESCE(r.failed_runs_count, 0) AS failed_runs_count,
    COALESCE(r.total_duration_seconds, 0) AS total_duration_seconds,
    r.last_run_finished_at,
    COALESCE(q.quarantined_rows_count, 0) AS quarantined_rows_count,
    COALESCE(w.warning_types_count, 0) AS warning_types_count,
    COALESCE(w.warning_affected_rows, 0) AS warning_affected_rows
FROM {{ source('audit', 'audit_batches') }} b
LEFT JOIN runs_agg r ON r.batch_id = b.batch_id
LEFT JOIN q_agg q ON q.batch_id = b.batch_id
LEFT JOIN w_agg w ON w.batch_id = b.batch_id
ORDER BY b.batch_id
