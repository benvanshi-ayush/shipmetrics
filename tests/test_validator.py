"""Integration tests for Phase 5 validation and quarantine rules."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

import psycopg
import pytest

from ingestion.config import TABLE_CONTRACTS, get_pg_dsn
from ingestion.db import ensure_raw_and_audit_schema
from ingestion.loader import load_batch
from ingestion.replay import sha256_file
from ingestion.validator import validate_batch


def _write_batch(batch_dir: Path, batch_id: str, table_rows: dict[str, list[list[str]]]) -> None:
    batch_dir.mkdir(parents=True, exist_ok=True)
    files_meta = {}
    for tbl, contract in TABLE_CONTRACTS.items():
        rows = table_rows.get(tbl, [])
        fpath = batch_dir / contract.source_filename
        with fpath.open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(contract.columns)
            w.writerows(rows)
        files_meta[tbl] = {
            "filename": contract.source_filename,
            "row_count": len(rows),
            "sha256": sha256_file(fpath),
            "is_reference": contract.is_reference,
        }
    core = {"batch_id": batch_id, "batch_end": f"{batch_id}-28T23:59:59Z", "files": files_meta}
    m_sha = hashlib.sha256(json.dumps(core, sort_keys=True).encode()).hexdigest()
    (batch_dir / "manifest.json").write_text(json.dumps({**core, "manifest_sha256": m_sha}), encoding="utf-8")


@pytest.fixture()
def test_db_conn():
    base_dsn = get_pg_dsn()
    admin_dsn = base_dsn.rsplit("/", 1)[0] + "/postgres"
    test_db = "shipmetrics_test_val"

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f"DROP DATABASE IF EXISTS {test_db} WITH (FORCE)")
        admin_conn.execute(f"CREATE DATABASE {test_db}")

    test_dsn = base_dsn.rsplit("/", 1)[0] + f"/{test_db}"
    with psycopg.connect(test_dsn) as conn:
        ensure_raw_and_audit_schema(conn)
        yield conn

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f"DROP DATABASE IF EXISTS {test_db} WITH (FORCE)")


def test_quarantines_bad_records_with_reasons_and_is_idempotent(tmp_path: Path, test_db_conn: psycopg.Connection):
    batch_dir = tmp_path / "2018-02"
    _write_batch(
        batch_dir,
        "2018-02",
        {
            "orders": [
                # Missing order_id
                ["", "cust-1", "delivered", "2018-02-01 10:00:00", "", "", "", "2018-02-10 00:00:00"],
                # Impossible timestamp order: delivered before carrier
                ["ord-bad-ts", "cust-2", "delivered", "2018-02-01 10:00:00", "2018-02-01 11:00:00", "2018-02-05 10:00:00", "2018-02-04 10:00:00", "2018-02-10 00:00:00"],
                # Valid order with carrier < approved (warning only)
                ["ord-warn", "cust-3", "delivered", "2018-02-01 10:00:00", "2018-02-03 10:00:00", "2018-02-02 10:00:00", "2018-02-06 10:00:00", "2018-02-10 00:00:00"],
            ],
            "order_items": [
                # Negative price
                ["ord-warn", "1", "prod-1", "sel-1", "2018-02-04 00:00:00", "-10.00", "5.00"],
            ],
            "order_reviews": [
                # Invalid review score 9
                ["rev-bad", "ord-warn", "9", "", "oops", "2018-02-07 00:00:00", "2018-02-07 12:00:00"],
            ],
            "products": [
                ["prod-1", "unmapped_cat", "10", "20", "1", "100", "10", "10", "10"],
            ],
        },
    )

    load_batch(test_db_conn, batch_dir)
    res1 = validate_batch(test_db_conn, "2018-02")
    res2 = validate_batch(test_db_conn, "2018-02")  # idempotent rerun
    assert res1.quarantined_rows == 4
    assert res2.quarantined_rows == 4

    with test_db_conn.cursor() as cur:
        cur.execute("SELECT table_name, reason_code FROM audit.quarantine_records ORDER BY table_name, reason_code")
        reasons = cur.fetchall()
        assert reasons == [
            ("order_items", "NEGATIVE_PRICE_OR_FREIGHT"),
            ("order_reviews", "INVALID_REVIEW_SCORE"),
            ("orders", "IMPOSSIBLE_TIMESTAMP_ORDER"),
            ("orders", "MISSING_KEY"),
        ]
        cur.execute("SELECT warning_code FROM audit.data_warnings ORDER BY warning_code")
        warnings = [r[0] for r in cur.fetchall()]
        assert "CARRIER_BEFORE_APPROVED" in warnings
        assert "MISSING_CATEGORY_OR_TRANSLATION" in warnings
