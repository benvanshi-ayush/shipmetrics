"""Generate deterministic synthetic Olist-schema CSV files into sample_data/ for CI and clean-checkout tests."""

from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from ingestion.config import PROJECT_ROOT, TABLE_CONTRACTS


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(rows)


def generate_synthetic_sample_data(out_dir: Path | None = None) -> Path:
    target = out_dir or (PROJECT_ROOT / "sample_data")
    rng = random.Random(42)

    routes = [
        ("SP", "RJ", 0.22),
        ("SP", "BA", 0.14),
        ("MG", "SP", 0.05),
    ]
    zips = {
        "SP": ("01001", "sao paulo", "-23.5505", "-46.6333"),
        "RJ": ("20040", "rio de janeiro", "-22.9068", "-43.1729"),
        "BA": ("40010", "salvador", "-12.9714", "-38.5014"),
        "MG": ("30110", "belo horizonte", "-19.9167", "-43.9345"),
    }

    sellers_rows = [
        ["syn_sel_sp", zips["SP"][0], zips["SP"][1], "SP"],
        ["syn_sel_mg", zips["MG"][0], zips["MG"][1], "MG"],
    ]
    products_rows = [
        ["syn_prod_1", "beleza_saude", "20", "120", "2", "350", "20", "15", "15"],
        ["syn_prod_2", "pc_gamer", "18", "200", "3", "1800", "40", "30", "20"],
    ]
    cat_rows = [["beleza_saude", "health_beauty"]]
    geo_rows = [[z, lat, lng, city, st] for st, (z, city, lat, lng) in zips.items()]

    orders_rows: list[list[str]] = []
    items_rows: list[list[str]] = []
    payments_rows: list[list[str]] = []
    reviews_rows: list[list[str]] = []
    customers_rows: list[list[str]] = []

    base_dates = [datetime(2018, 1, 5, 10, 0, 0), datetime(2018, 2, 5, 10, 0, 0), datetime(2018, 3, 5, 10, 0, 0)]
    idx = 0
    for s_state, c_state, late_prob in routes:
        seller_id = "syn_sel_sp" if s_state == "SP" else "syn_sel_mg"
        for i in range(60):
            idx += 1
            oid = f"syn_ord_{idx:04d}"
            cid = f"syn_cust_{idx:04d}"
            cuid = f"syn_uniq_{(idx % 50) + 1:04d}"
            p_dt = base_dates[i % 3] + timedelta(days=(i % 20), hours=(i % 10))
            a_dt = p_dt + timedelta(hours=2)
            c_dt = p_dt + timedelta(days=2)
            est_dt = datetime(p_dt.year, p_dt.month, p_dt.day) + timedelta(days=10)
            is_late = rng.random() < late_prob
            deliv_dt = est_dt + timedelta(days=4 if is_late else -2, hours=14)

            orders_rows.append([
                oid, cid, "delivered",
                p_dt.strftime("%Y-%m-%d %H:%M:%S"),
                a_dt.strftime("%Y-%m-%d %H:%M:%S"),
                c_dt.strftime("%Y-%m-%d %H:%M:%S"),
                deliv_dt.strftime("%Y-%m-%d %H:%M:%S"),
                est_dt.strftime("%Y-%m-%d %H:%M:%S"),
            ])
            customers_rows.append([cid, cuid, zips[c_state][0], zips[c_state][1], c_state])
            price = 75.0 + (i % 5) * 10.0
            freight = 18.5
            items_rows.append([oid, "1", "syn_prod_1" if i % 2 == 0 else "syn_prod_2", seller_id, (p_dt + timedelta(days=4)).strftime("%Y-%m-%d %H:%M:%S"), f"{price:.2f}", f"{freight:.2f}"])
            payments_rows.append([oid, "1", "credit_card" if i % 3 else "boleto", "1", f"{price + freight:.2f}"])
            score = 2 if is_late else 5
            rev_dt = deliv_dt + timedelta(days=1)
            reviews_rows.append([f"syn_rev_{idx:04d}", oid, str(score), "", "synthetic review", rev_dt.strftime("%Y-%m-%d 00:00:00"), (rev_dt + timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S")])

    # Add 1 multi-seller order + 1 open overdue order + 1 quarantined impossible-timestamp order
    orders_rows.extend([
        ["syn_ord_multi", "syn_cust_multi", "delivered", "2018-02-10 10:00:00", "2018-02-10 11:00:00", "2018-02-11 10:00:00", "2018-02-15 14:00:00", "2018-02-20 00:00:00"],
        ["syn_ord_overdue", "syn_cust_overdue", "shipped", "2018-02-15 10:00:00", "2018-02-15 11:00:00", "2018-02-16 10:00:00", "", "2018-02-25 00:00:00"],
        ["syn_ord_badts", "syn_cust_badts", "delivered", "2018-03-05 10:00:00", "2018-03-05 11:00:00", "2018-03-08 10:00:00", "2018-03-07 10:00:00", "2018-03-15 00:00:00"],
    ])
    customers_rows.extend([
        ["syn_cust_multi", "syn_uniq_multi", zips["RJ"][0], zips["RJ"][1], "RJ"],
        ["syn_cust_overdue", "syn_uniq_overdue", zips["BA"][0], zips["BA"][1], "BA"],
        ["syn_cust_badts", "syn_uniq_badts", zips["SP"][0], zips["SP"][1], "SP"],
    ])
    items_rows.extend([
        ["syn_ord_multi", "1", "syn_prod_1", "syn_sel_sp", "2018-02-14 00:00:00", "50.00", "10.00"],
        ["syn_ord_multi", "2", "syn_prod_2", "syn_sel_mg", "2018-02-14 00:00:00", "60.00", "12.00"],
        ["syn_ord_overdue", "1", "syn_prod_1", "syn_sel_sp", "2018-02-20 00:00:00", "45.00", "12.00"],
        ["syn_ord_badts", "1", "syn_prod_1", "syn_sel_sp", "2018-03-09 00:00:00", "30.00", "8.00"],
    ])
    payments_rows.extend([
        ["syn_ord_multi", "1", "credit_card", "2", "132.00"],
        ["syn_ord_overdue", "1", "boleto", "1", "57.00"],
        ["syn_ord_badts", "1", "credit_card", "1", "38.00"],
    ])

    mapping = {
        "orders": orders_rows,
        "order_items": items_rows,
        "order_payments": payments_rows,
        "order_reviews": reviews_rows,
        "customers": customers_rows,
        "sellers": sellers_rows,
        "products": products_rows,
        "geolocation": geo_rows,
        "category_translation": cat_rows,
    }
    for tbl, rows in mapping.items():
        contract = TABLE_CONTRACTS[tbl]
        _write_csv(target / contract.source_filename, contract.columns, rows)
    return target


if __name__ == "__main__":
    path = generate_synthetic_sample_data()
    print(f"Generated synthetic sample_data in {path}")
