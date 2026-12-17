"""Integration test verifying late-month delivery updates and month-by-month vs full-load backfill equivalence."""

from __future__ import annotations

import csv
import os
import subprocess
from pathlib import Path

import psycopg
import pytest

from ingestion.config import PROJECT_ROOT, TABLE_CONTRACTS, get_pg_dsn
from ingestion.db import ensure_raw_and_audit_schema
from ingestion.loader import load_batch
from ingestion.replay import generate_batches
from ingestion.validator import validate_batch


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(rows)


def _create_backfill_source(src: Path) -> None:
    _write_csv(
        src / TABLE_CONTRACTS["orders"].source_filename,
        TABLE_CONTRACTS["orders"].columns,
        [
            # Delivered in a later month (2018-02) after Jan purchase
            [
                "ord-late-upd",
                "cust-1",
                "delivered",
                "2018-01-20 10:00:00",
                "2018-01-20 11:00:00",
                "2018-01-25 09:00:00",
                "2018-02-08 14:00:00",
                "2018-02-05 00:00:00",
            ],
            # On-time Feb order
            [
                "ord-feb-ok",
                "cust-2",
                "delivered",
                "2018-02-05 08:00:00",
                "2018-02-05 09:00:00",
                "2018-02-06 10:00:00",
                "2018-02-10 16:00:00",
                "2018-02-20 00:00:00",
            ],
            # Multi-seller March order (excluded from route attribution)
            [
                "ord-multi",
                "cust-3",
                "delivered",
                "2018-03-04 12:00:00",
                "2018-03-04 13:00:00",
                "2018-03-05 10:00:00",
                "2018-03-09 12:00:00",
                "2018-03-15 00:00:00",
            ],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_items"].source_filename,
        TABLE_CONTRACTS["order_items"].columns,
        [
            ["ord-late-upd", "1", "prod-1", "sel-sp", "2018-01-26 00:00:00", "120.00", "20.00"],
            ["ord-feb-ok", "1", "prod-1", "sel-sp", "2018-02-10 00:00:00", "80.00", "15.00"],
            ["ord-multi", "1", "prod-1", "sel-sp", "2018-03-08 00:00:00", "40.00", "10.00"],
            ["ord-multi", "2", "prod-1", "sel-rj", "2018-03-08 00:00:00", "60.00", "12.00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_payments"].source_filename,
        TABLE_CONTRACTS["order_payments"].columns,
        [
            ["ord-late-upd", "1", "credit_card", "1", "140.00"],
            ["ord-feb-ok", "1", "boleto", "1", "95.00"],
            ["ord-multi", "1", "credit_card", "2", "122.00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["order_reviews"].source_filename,
        TABLE_CONTRACTS["order_reviews"].columns,
        [
            # Repeated review_id across two orders
            ["rev-shared", "ord-late-upd", "2", "", "late", "2018-02-09 00:00:00", "2018-02-09 12:00:00"],
            ["rev-shared", "ord-feb-ok", "2", "", "late", "2018-02-11 00:00:00", "2018-02-11 12:00:00"],
            ["rev-multi", "ord-multi", "5", "", "ok", "2018-03-10 00:00:00", "2018-03-10 15:00:00"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["customers"].source_filename,
        TABLE_CONTRACTS["customers"].columns,
        [
            ["cust-1", "u-1", "20040", "rio de janeiro", "RJ"],
            ["cust-2", "u-2", "20040", "rio de janeiro", "RJ"],
            ["cust-3", "u-3", "30110", "belo horizonte", "MG"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["sellers"].source_filename,
        TABLE_CONTRACTS["sellers"].columns,
        [
            ["sel-sp", "01001", "sao paulo", "SP"],
            ["sel-rj", "20040", "rio de janeiro", "RJ"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["products"].source_filename,
        TABLE_CONTRACTS["products"].columns,
        [["prod-1", "beleza_saude", "10", "50", "1", "200", "10", "10", "10"]],
    )
    _write_csv(
        src / TABLE_CONTRACTS["geolocation"].source_filename,
        TABLE_CONTRACTS["geolocation"].columns,
        [
            ["01001", "-23.55", "-46.63", "sao paulo", "SP"],
            ["20040", "-22.90", "-43.17", "rio de janeiro", "RJ"],
            ["30110", "-19.91", "-43.93", "belo horizonte", "MG"],
        ],
    )
    _write_csv(
        src / TABLE_CONTRACTS["category_translation"].source_filename,
        TABLE_CONTRACTS["category_translation"].columns,
        [["beleza_saude", "health_beauty"]],
    )


def _fresh_db(admin_dsn: str, db_name: str) -> str:
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {db_name}")
    dsn = admin_dsn.rsplit("/", 1)[0] + f"/{db_name}"
    with psycopg.connect(dsn) as conn:
        ensure_raw_and_audit_schema(conn)
    return dsn


def _run_dbt_for_db(db_name: str) -> None:
    env = os.environ.copy()
    env["SHIPMETRICS_PG_DB"] = db_name
    dbt_bin = PROJECT_ROOT / ".venv" / ("Scripts/dbt.exe" if os.name == "nt" else "bin/dbt")
    if not dbt_bin.exists():
        dbt_bin = Path("dbt")
    subprocess.run([str(dbt_bin), "build", "--profiles-dir", "."], cwd=PROJECT_ROOT / "dbt", env=env, check=True)


def test_late_update_and_backfill_equivalence(tmp_path: Path):
    base_dsn = get_pg_dsn()
    admin_dsn = base_dsn.rsplit("/", 1)[0] + "/postgres"

    src = tmp_path / "src"
    landing = tmp_path / "landing"
    _create_backfill_source(src)
    summary = generate_batches(src, landing)
    assert summary.batches_generated == ["2018-01", "2018-02", "2018-03"]

    db_seq = "shipmetrics_test_seq"
    db_full = "shipmetrics_test_full"
    dsn_seq = _fresh_db(admin_dsn, db_seq)
    dsn_full = _fresh_db(admin_dsn, db_full)

    try:
        # 1. Incremental month-by-month load + verify late update in 2018-01 vs 2018-02
        with psycopg.connect(dsn_seq) as conn:
            load_batch(conn, landing / "2018-01")
            validate_batch(conn, "2018-01")
        _run_dbt_for_db(db_seq)

        with psycopg.connect(dsn_seq) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT order_status, order_delivered_customer_date FROM marts.fact_orders WHERE order_id = 'ord-late-upd'")
                status_jan, deliv_jan = cur.fetchone()
                assert status_jan == "shipped"
                assert deliv_jan is None

        with psycopg.connect(dsn_seq) as conn:
            for b in ("2018-02", "2018-03"):
                load_batch(conn, landing / b)
                validate_batch(conn, b)
        _run_dbt_for_db(db_seq)

        with psycopg.connect(dsn_seq) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT order_status, is_late_delivery FROM marts.fact_orders WHERE order_id = 'ord-late-upd'")
                status_final, is_late = cur.fetchone()
                assert status_final == "delivered"
                assert is_late is True

        # 2. One-time full backfill load on db_full
        with psycopg.connect(dsn_full) as conn:
            for b in ("2018-01", "2018-02", "2018-03"):
                load_batch(conn, landing / b)
                validate_batch(conn, b)
        _run_dbt_for_db(db_full)

        # 3. Compare business outputs between sequential and full backfill
        with psycopg.connect(dsn_seq) as c1, psycopg.connect(dsn_full) as c2:
            q_orders = "SELECT order_id, order_status, is_late_delivery, is_multi_seller, items_price_total, payment_total, avg_review_score FROM marts.fact_orders ORDER BY order_id"
            q_routes = "SELECT evaluation_window, seller_state, customer_state, delivered_orders, late_orders, priority_score, excluded_multi_seller_orders FROM marts.mart_route_priority ORDER BY 1,2,3"
            assert c1.execute(q_orders).fetchall() == c2.execute(q_orders).fetchall()
            assert c1.execute(q_routes).fetchall() == c2.execute(q_routes).fetchall()
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
            admin_conn.execute(f"DROP DATABASE IF EXISTS {db_seq} WITH (FORCE)")
            admin_conn.execute(f"DROP DATABASE IF EXISTS {db_full} WITH (FORCE)")
