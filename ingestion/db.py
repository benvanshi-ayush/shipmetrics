"""PostgreSQL connection, schema initialization, and audit run helpers."""

from __future__ import annotations

import time
import uuid
from contextlib import contextmanager
from typing import Iterator

import psycopg

from ingestion.config import PROJECT_ROOT, get_pg_dsn


def get_connection(dsn: str | None = None, autocommit: bool = False) -> psycopg.Connection:
    """Open a PostgreSQL connection."""
    return psycopg.connect(dsn or get_pg_dsn(), autocommit=autocommit)


def ensure_raw_and_audit_schema(conn: psycopg.Connection) -> None:
    """Execute the idempotent raw and audit DDL script."""
    ddl_path = PROJECT_ROOT / "sql" / "ddl" / "01_raw_and_audit.sql"
    ddl_sql = ddl_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(ddl_sql)
    conn.commit()


@contextmanager
def track_pipeline_run(
    conn: psycopg.Connection,
    dag_id: str,
    task_id: str,
    batch_id: str | None = None,
) -> Iterator[dict]:
    """Record pipeline task run start, metrics, status, and duration in audit.audit_pipeline_runs."""
    run_id = f"{dag_id}__{task_id}__{batch_id or 'all'}__{uuid.uuid4().hex[:8]}"
    started = time.monotonic()
    metrics = {
        "run_id": run_id,
        "status": "succeeded",
        "rows_read": 0,
        "rows_loaded": 0,
        "rows_quarantined": 0,
        "warnings_count": 0,
        "error_message": None,
    }

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.audit_pipeline_runs (run_id, dag_id, task_id, batch_id, status, started_at)
            VALUES (%s, %s, %s, %s, 'running', NOW())
            """,
            (run_id, dag_id, task_id, batch_id),
        )
    conn.commit()

    try:
        yield metrics
    except Exception as exc:
        metrics["status"] = "failed"
        metrics["error_message"] = str(exc)[:1000]
        duration = round(time.monotonic() - started, 3)
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE audit.audit_pipeline_runs
                SET status = 'failed',
                    rows_read = %s,
                    rows_loaded = %s,
                    rows_quarantined = %s,
                    warnings_count = %s,
                    duration_seconds = %s,
                    error_message = %s,
                    finished_at = NOW()
                WHERE run_id = %s
                """,
                (
                    metrics["rows_read"],
                    metrics["rows_loaded"],
                    metrics["rows_quarantined"],
                    metrics["warnings_count"],
                    duration,
                    metrics["error_message"],
                    run_id,
                ),
            )
        conn.commit()
        raise
    else:
        duration = round(time.monotonic() - started, 3)
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE audit.audit_pipeline_runs
                SET status = %s,
                    rows_read = %s,
                    rows_loaded = %s,
                    rows_quarantined = %s,
                    warnings_count = %s,
                    duration_seconds = %s,
                    error_message = %s,
                    finished_at = NOW()
                WHERE run_id = %s
                """,
                (
                    metrics["status"],
                    metrics["rows_read"],
                    metrics["rows_loaded"],
                    metrics["rows_quarantined"],
                    metrics["warnings_count"],
                    duration,
                    metrics["error_message"],
                    run_id,
                ),
            )
        conn.commit()
