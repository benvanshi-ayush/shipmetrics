"""Batch data quality validator: quarantines bad rows and logs non-blocking warnings."""

from __future__ import annotations

import argparse
import statistics
from dataclasses import dataclass

import psycopg

from ingestion.db import ensure_raw_and_audit_schema, get_connection, track_pipeline_run


@dataclass(frozen=True)
class ValidationResult:
    batch_id: str
    quarantined_rows: int
    warnings_logged: int


QUARANTINE_QUERIES: list[tuple[str, str, str, str]] = [
    (
        "orders",
        "MISSING_KEY",
        "Missing order_id or customer_id",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'orders', COALESCE(NULLIF(TRIM(order_id), ''), 'UNKNOWN'),
            _record_position, 'MISSING_KEY', 'Missing order_id or customer_id',
            to_jsonb(r)
        FROM raw.orders r
        WHERE _batch_id = %s
          AND (NULLIF(TRIM(order_id), '') IS NULL OR NULLIF(TRIM(customer_id), '') IS NULL)
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "orders",
        "IMPOSSIBLE_TIMESTAMP_ORDER",
        "Impossible timestamp order (carrier < purchase, delivered < carrier, delivered < purchase, or approved < purchase)",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'orders', order_id, _record_position,
            'IMPOSSIBLE_TIMESTAMP_ORDER',
            CONCAT_WS('; ',
                CASE WHEN NULLIF(order_approved_at, '')::timestamp < NULLIF(order_purchase_timestamp, '')::timestamp
                     THEN 'approved_before_purchase' END,
                CASE WHEN NULLIF(order_delivered_carrier_date, '')::timestamp < NULLIF(order_purchase_timestamp, '')::timestamp
                     THEN 'carrier_before_purchase' END,
                CASE WHEN NULLIF(order_delivered_customer_date, '')::timestamp < NULLIF(order_delivered_carrier_date, '')::timestamp
                     THEN 'delivered_before_carrier' END,
                CASE WHEN NULLIF(order_delivered_customer_date, '')::timestamp < NULLIF(order_purchase_timestamp, '')::timestamp
                     THEN 'delivered_before_purchase' END
            ),
            to_jsonb(r)
        FROM raw.orders r
        WHERE _batch_id = %s
          AND (
              (NULLIF(order_approved_at, '') IS NOT NULL AND NULLIF(order_purchase_timestamp, '') IS NOT NULL
               AND order_approved_at::timestamp < order_purchase_timestamp::timestamp)
           OR (NULLIF(order_delivered_carrier_date, '') IS NOT NULL AND NULLIF(order_purchase_timestamp, '') IS NOT NULL
               AND order_delivered_carrier_date::timestamp < order_purchase_timestamp::timestamp)
           OR (NULLIF(order_delivered_customer_date, '') IS NOT NULL AND NULLIF(order_delivered_carrier_date, '') IS NOT NULL
               AND order_delivered_customer_date::timestamp < order_delivered_carrier_date::timestamp)
           OR (NULLIF(order_delivered_customer_date, '') IS NOT NULL AND NULLIF(order_purchase_timestamp, '') IS NOT NULL
               AND order_delivered_customer_date::timestamp < order_purchase_timestamp::timestamp)
          )
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_items",
        "MISSING_KEY",
        "Missing order_id, product_id, or seller_id",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_items',
            CONCAT_WS(':', COALESCE(NULLIF(TRIM(order_id), ''), 'UNKNOWN'), COALESCE(order_item_id, '')),
            _record_position, 'MISSING_KEY', 'Missing order_id, product_id, or seller_id',
            to_jsonb(r)
        FROM raw.order_items r
        WHERE _batch_id = %s
          AND (NULLIF(TRIM(order_id), '') IS NULL
               OR NULLIF(TRIM(product_id), '') IS NULL
               OR NULLIF(TRIM(seller_id), '') IS NULL)
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_items",
        "NEGATIVE_PRICE_OR_FREIGHT",
        "Item price <= 0 or freight_value < 0",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_items',
            CONCAT_WS(':', order_id, order_item_id),
            _record_position, 'NEGATIVE_PRICE_OR_FREIGHT',
            CONCAT('price=', price, ', freight_value=', freight_value),
            to_jsonb(r)
        FROM raw.order_items r
        WHERE _batch_id = %s
          AND (
              (NULLIF(TRIM(price), '') IS NOT NULL AND price::numeric <= 0)
           OR (NULLIF(TRIM(freight_value), '') IS NOT NULL AND freight_value::numeric < 0)
          )
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_payments",
        "MISSING_KEY",
        "Missing order_id",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_payments', COALESCE(NULLIF(TRIM(order_id), ''), 'UNKNOWN'),
            _record_position, 'MISSING_KEY', 'Missing order_id',
            to_jsonb(r)
        FROM raw.order_payments r
        WHERE _batch_id = %s
          AND NULLIF(TRIM(order_id), '') IS NULL
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_payments",
        "NEGATIVE_PRICE_OR_FREIGHT",
        "Negative payment_value",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_payments',
            CONCAT_WS(':', order_id, payment_sequential),
            _record_position, 'NEGATIVE_PRICE_OR_FREIGHT',
            CONCAT('payment_value=', payment_value),
            to_jsonb(r)
        FROM raw.order_payments r
        WHERE _batch_id = %s
          AND NULLIF(TRIM(payment_value), '') IS NOT NULL
          AND payment_value::numeric < 0
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_reviews",
        "MISSING_KEY",
        "Missing review_id or order_id",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_reviews',
            CONCAT_WS(':', COALESCE(NULLIF(TRIM(review_id), ''), 'UNKNOWN'), COALESCE(NULLIF(TRIM(order_id), ''), 'UNKNOWN')),
            _record_position, 'MISSING_KEY', 'Missing review_id or order_id',
            to_jsonb(r)
        FROM raw.order_reviews r
        WHERE _batch_id = %s
          AND (NULLIF(TRIM(review_id), '') IS NULL OR NULLIF(TRIM(order_id), '') IS NULL)
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
    (
        "order_reviews",
        "INVALID_REVIEW_SCORE",
        "review_score is not an integer in 1..5",
        """
        INSERT INTO audit.quarantine_records
            (batch_id, table_name, business_key, record_position, reason_code, reason_detail, raw_payload)
        SELECT
            _batch_id, 'order_reviews',
            CONCAT_WS(':', review_id, order_id),
            _record_position, 'INVALID_REVIEW_SCORE',
            CONCAT('review_score=', COALESCE(review_score, 'NULL')),
            to_jsonb(r)
        FROM raw.order_reviews r
        WHERE _batch_id = %s
          AND (TRIM(COALESCE(review_score, '')) !~ '^[1-5]$')
        ON CONFLICT (batch_id, table_name, record_position, reason_code) DO NOTHING
        """,
    ),
]


WARNING_QUERIES: list[tuple[str, str, str, str]] = [
    (
        "orders",
        "CARRIER_BEFORE_APPROVED",
        "Orders where carrier handover precedes approval timestamp (kept as warning)",
        "SELECT COUNT(*) FROM raw.orders WHERE _batch_id = %s AND NULLIF(order_delivered_carrier_date, '') IS NOT NULL AND NULLIF(order_approved_at, '') IS NOT NULL AND order_delivered_carrier_date::timestamp < order_approved_at::timestamp",
    ),
    (
        "orders",
        "DELIVERED_MISSING_TIMESTAMP",
        "Orders with delivered status but missing delivery timestamp",
        "SELECT COUNT(*) FROM raw.orders WHERE _batch_id = %s AND order_status = 'delivered' AND NULLIF(order_delivered_customer_date, '') IS NULL",
    ),
    (
        "order_payments",
        "ZERO_PAYMENT_VALUE",
        "Payments with payment_value = 0",
        "SELECT COUNT(*) FROM raw.order_payments WHERE _batch_id = %s AND NULLIF(TRIM(payment_value), '') IS NOT NULL AND payment_value::numeric = 0",
    ),
    (
        "products",
        "MISSING_CATEGORY_OR_TRANSLATION",
        "Products missing category name or missing English translation",
        """
        SELECT COUNT(*)
        FROM raw.products p
        LEFT JOIN raw.category_translation ct
          ON ct.product_category_name = p.product_category_name
        WHERE p._batch_id = %s
          AND (NULLIF(TRIM(p.product_category_name), '') IS NULL OR ct.product_category_name_english IS NULL)
        """,
    ),
]


def _upsert_warning(
    cur: psycopg.Cursor,
    batch_id: str,
    table_name: str,
    warning_code: str,
    warning_detail: str,
    affected_rows: int,
) -> None:
    cur.execute(
        """
        INSERT INTO audit.data_warnings (batch_id, table_name, warning_code, warning_detail, affected_rows)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (batch_id, table_name, warning_code)
        DO UPDATE SET warning_detail = EXCLUDED.warning_detail,
                      affected_rows = EXCLUDED.affected_rows,
                      logged_at = NOW()
        """,
        (batch_id, table_name, warning_code, warning_detail, affected_rows),
    )


def validate_batch(
    conn: psycopg.Connection,
    batch_id: str,
    dag_id: str = "manual",
    task_id: str = "validate_batch",
) -> ValidationResult:
    """Run quarantine and warning checks for an already-loaded batch_id."""
    ensure_raw_and_audit_schema(conn)

    with track_pipeline_run(conn, dag_id=dag_id, task_id=task_id, batch_id=batch_id) as run_metrics:
        quarantined_new = 0
        warnings_logged = 0

        with conn.transaction():
            with conn.cursor() as cur:
                for _tbl, _code, _desc, sql in QUARANTINE_QUERIES:
                    cur.execute(sql, (batch_id,))
                    quarantined_new += cur.rowcount

                for tbl, code, desc, count_sql in WARNING_QUERIES:
                    cur.execute(count_sql, (batch_id,))
                    cnt = int(cur.fetchone()[0])
                    if cnt > 0:
                        _upsert_warning(cur, batch_id, tbl, code, desc, cnt)
                        warnings_logged += 1

                # Unusual batch row count warning against trailing 3 batches
                cur.execute(
                    """
                    SELECT f.batch_id, f.row_count
                    FROM audit.audit_batch_files f
                    JOIN audit.audit_batches b ON b.batch_id = f.batch_id
                    WHERE f.table_name = 'orders' AND b.status = 'succeeded' AND f.batch_id <= %s
                    ORDER BY f.batch_id DESC
                    LIMIT 4
                    """,
                    (batch_id,),
                )
                recent = cur.fetchall()
                if len(recent) == 4 and recent[0][0] == batch_id:
                    current_cnt = int(recent[0][1])
                    prior_counts = [int(r[1]) for r in recent[1:]]
                    med = statistics.median(prior_counts)
                    if med > 0 and (current_cnt < 0.5 * med or current_cnt > 2.0 * med):
                        _upsert_warning(
                            cur,
                            batch_id,
                            "orders",
                            "UNUSUAL_BATCH_ROW_COUNT",
                            f"Order rows ({current_cnt}) deviate >50% from trailing 3-batch median ({med})",
                            current_cnt,
                        )
                        warnings_logged += 1

                cur.execute("SELECT COUNT(*) FROM audit.quarantine_records WHERE batch_id = %s", (batch_id,))
                total_quarantined_for_batch = int(cur.fetchone()[0])

        run_metrics["rows_quarantined"] = total_quarantined_for_batch
        run_metrics["warnings_count"] = warnings_logged
        return ValidationResult(
            batch_id=batch_id,
            quarantined_rows=total_quarantined_for_batch,
            warnings_logged=warnings_logged,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate raw batch records and quarantine bad rows.")
    parser.add_argument("--batch", help="Validate specific YYYY-MM batch")
    parser.add_argument("--all", action="store_true", help="Validate all succeeded batches")
    args = parser.parse_args()

    with get_connection() as conn:
        if args.batch:
            res = validate_batch(conn, args.batch)
            print(f"{res.batch_id}: quarantined={res.quarantined_rows}, warnings={res.warnings_logged}")
            return
        if args.all:
            with conn.cursor() as cur:
                cur.execute("SELECT batch_id FROM audit.audit_batches WHERE status = 'succeeded' ORDER BY batch_id")
                batches = [r[0] for r in cur.fetchall()]
            for bid in batches:
                res = validate_batch(conn, bid)
                print(f"{res.batch_id}: quarantined={res.quarantined_rows}, warnings={res.warnings_logged}")
            return
        raise SystemExit("Specify --batch YYYY-MM or --all")


if __name__ == "__main__":
    main()
