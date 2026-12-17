"""Atomic marts publishing after dbt tests pass (protects dashboard from broken builds)."""

from __future__ import annotations

import argparse
import os

from psycopg import sql

from ingestion.db import ensure_raw_and_audit_schema, get_connection, track_pipeline_run


def publish_marts(
    source_schema: str = "marts_build",
    target_schema: str = "marts",
    batch_id: str | None = None,
    dag_id: str = "manual",
    task_id: str = "publish_marts",
) -> list[str]:
    """Atomically swap tested tables from source_schema into target_schema inside one transaction."""
    ro_user = os.getenv("METABASE_RO_USER", "metabase_ro")

    with get_connection() as conn:
        ensure_raw_and_audit_schema(conn)
        with track_pipeline_run(conn, dag_id=dag_id, task_id=task_id, batch_id=batch_id) as metrics:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(target_schema)))
                    cur.execute(
                        """
                        SELECT tablename
                        FROM pg_tables
                        WHERE schemaname = %s
                        ORDER BY tablename
                        """,
                        (source_schema,),
                    )
                    tables = [row[0] for row in cur.fetchall()]
                    if not tables:
                        raise RuntimeError(f"No tables found in source schema '{source_schema}' to publish")

                    for tbl in tables:
                        cur.execute(
                            sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE").format(
                                sql.Identifier(target_schema),
                                sql.Identifier(tbl),
                            )
                        )
                        cur.execute(
                            sql.SQL("ALTER TABLE {}.{} SET SCHEMA {}").format(
                                sql.Identifier(source_schema),
                                sql.Identifier(tbl),
                                sql.Identifier(target_schema),
                            )
                        )

                    cur.execute(
                        "SELECT 1 FROM pg_roles WHERE rolname = %s",
                        (ro_user,),
                    )
                    if cur.fetchone() is not None:
                        cur.execute(
                            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                                sql.Identifier(target_schema),
                                sql.Identifier(ro_user),
                            )
                        )
                        cur.execute(
                            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                                sql.Identifier(target_schema),
                                sql.Identifier(ro_user),
                            )
                        )

            metrics["rows_loaded"] = len(tables)
            return tables


def main() -> None:
    parser = argparse.ArgumentParser(description="Atomically publish tested dbt marts schema.")
    parser.add_argument("--source-schema", default="marts_build")
    parser.add_argument("--target-schema", default="marts")
    parser.add_argument("--batch", default=None)
    args = parser.parse_args()

    published = publish_marts(
        source_schema=args.source_schema,
        target_schema=args.target_schema,
        batch_id=args.batch,
    )
    print(f"Published {len(published)} tables from {args.source_schema} -> {args.target_schema}: {published}")


if __name__ == "__main__":
    main()
