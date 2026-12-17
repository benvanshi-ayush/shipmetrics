"""Integration tests for transactional raw loading, idempotency, checksum conflict, and failure recovery."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import psycopg
import pytest

from ingestion.config import TABLE_CONTRACTS, get_pg_dsn
from ingestion.db import ensure_raw_and_audit_schema
from ingestion.loader import ChecksumConflictError, load_batch
from ingestion.replay import generate_batches, sha256_file


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(rows)


def _create_mini_source(src: Path) -> None:
    _write_csv(
        src / TABLE_CONTRACTS["orders"].source_filename,
        TABLE_CONTRACTS["orders"].columns,
        [
            [
                "ord-1",
                "cust-1",
                "delivered",
                "2018-01-15 10:00:00",
                "2018-01-15 11:00:00",
                "2018-01-17 09:00:00",
                "2018-02-05 14:00:00",
                "2018-02-10 00:00:00",
            ],
            [
                "ord-2",
                "cust-2",
                "delivered",
                "2018-02-02 08:00:00",
                "2018-02-02 09:00:00",
                "2018-02-03 10:00:00",
                "2018-02-06 16:00:00",
                "2018-02-12 00:00:00",
            ],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_items"].source_filename,
        TABLE_CONTRACTS["order_items"].columns,
        [
            ["ord-1", "1", "prod-1", "sel-1", "2018-01-20 00:00:00", "100.00", "15.00"],
            ["ord-2", "1", "prod-1", "sel-1", "2018-02-08 00:00:00", "50.00", "10.00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_payments"].source_filename,
        TABLE_CONTRACTS["order_payments"].columns,
        [
            ["ord-1", "1", "credit_card", "2", "115.00"],
            ["ord-2", "1", "boleto", "1", "60.00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_reviews"].source_filename,
        TABLE_CONTRACTS["order_reviews"].columns,
        [
            ["rev-1", "ord-1", "5", "", "fast", "2018-02-06 00:00:00", "2018-02-06 12:00:00"],
            ["rev-2", "ord-2", "4", "", "ok", "2018-02-07 00:00:00", "2018-02-08 08:00:00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["customers"].source_filename,
        TABLE_CONTRACTS["customers"].columns,
        [
            ["cust-1", "uniq-1", "01001", "sao paulo", "SP"],
            ["cust-2", "uniq-2", "20040", "rio de janeiro", "RJ"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["sellers"].source_filename,
        TABLE_CONTRACTS["sellers"].columns,
        [["sel-1", "13023", "campinas", "SP"]],
    )
    _write_csv(
        src / TABLE_CONTRACTS["products"].source_filename,
        TABLE_CONTRACTS["products"].columns,
        [["prod-1", "beleza_saude", "10", "50", "1", "200", "10", "10", "10"]],
    )
    _write_csv(
        src / TABLE_CONTRACTS["geolocation"].source_filename,
        TABLE_CONTRACTS["geolocation"].columns,
        [["01001", "-23.55", "-46.63", "sao paulo", "SP"]],
    )
    _write_csv(
        src / TABLE_CONTRACTS["category_translation"].source_filename,
        TABLE_CONTRACTS["category_translation"].columns,
        [["beleza_saude", "health_beauty"]],
    )


@pytest.fixture()
def test_db_conn():
    base_dsn = get_pg_dsn()
    admin_dsn = base_dsn.rsplit("/", 1)[0] + "/postgres"
    test_db = "shipmetrics_test_int"

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f"DROP DATABASE IF EXISTS {test_db} WITH (FORCE)")
        admin_conn.execute(f"CREATE DATABASE {test_db}")

    test_dsn = base_dsn.rsplit("/", 1)[0] + f"/{test_db}"
    with psycopg.connect(test_dsn) as conn:
        ensure_raw_and_audit_schema(conn)
        yield conn

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(f"DROP DATABASE IF EXISTS {test_db} WITH (FORCE)")


def test_idempotency_checksum_conflict_and_recovery(tmp_path: Path, test_db_conn: psycopg.Connection):
    src = tmp_path / "raw_src"
    landing = tmp_path / "landing"
    _create_mini_source(src)
    summary = generate_batches(src, landing)
    assert summary.batches_generated == ["2018-01", "2018-02"]

    # 1. Load 2018-01 once, then reload -> skipped with 0 duplicates
    res1 = load_batch(test_db_conn, landing / "2018-01")
    assert res1.status == "loaded"
    res1_dup = load_batch(test_db_conn, landing / "2018-01")
    assert res1_dup.status == "skipped"

    with test_db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.orders WHERE _batch_id = '2018-01'")
        assert cur.fetchone()[0] == 1

    # 2. Simulated mid-load failure on 2018-02 leaves 0 partial rows, then retry succeeds
    with pytest.raises(RuntimeError, match="Simulated mid-load failure"):
        load_batch(test_db_conn, landing / "2018-02", simulate_failure_table="order_items")

    with test_db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.orders WHERE _batch_id = '2018-02'")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT status FROM audit.audit_pipeline_runs WHERE batch_id = '2018-02' ORDER BY started_at DESC LIMIT 1")
        assert cur.fetchone()[0] == "failed"

    res2 = load_batch(test_db_conn, landing / "2018-02")
    assert res2.status == "loaded"

    with test_db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.orders WHERE order_id = 'ord-1'")
        # ord-1 appeared in 2018-01 (shipped) and 2018-02 (delivered)
        assert cur.fetchone()[0] == 2

    # 3. Checksum conflict under already-loaded batch fails loudly
    manifest_path = landing / "2018-01" / "manifest.json"
    orders_csv = landing / "2018-01" / TABLE_CONTRACTS["orders"].source_filename
    orders_csv.write_text(orders_csv.read_text(encoding="utf-8").replace(",approved,", ",shipped,"), encoding="utf-8")
    m = json.loads(manifest_path.read_text(encoding="utf-8"))
    m["files"]["orders"]["sha256"] = sha256_file(orders_csv)
    m["manifest_sha256"] = "tampered_manifest_sha"
    manifest_path.write_text(json.dumps(m), encoding="utf-8")

    with pytest.raises(ChecksumConflictError):
        load_batch(test_db_conn, landing / "2018-01")
