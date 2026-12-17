"""Monthly point-in-time batch replay generator with zero future leakage."""

from __future__ import annotations

import argparse
import calendar
import csv
import hashlib
import json
import os
import shutil
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from ingestion.config import TABLE_CONTRACTS, get_data_dir

DT_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d")


def parse_dt(value: str | None) -> datetime | None:
    """Parse Olist timestamp strings into naive datetime objects."""
    if not value or not value.strip():
        return None
    text = value.strip()
    for fmt in DT_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def month_bounds(batch_id: str) -> tuple[datetime, datetime]:
    """Return inclusive (start, end) datetimes for a YYYY-MM batch ID."""
    year, month = map(int, batch_id.split("-"))
    last_day = calendar.monthrange(year, month)[1]
    return datetime(year, month, 1, 0, 0, 0), datetime(year, month, last_day, 23, 59, 59)


def iter_months(start_ym: str, end_ym: str) -> list[str]:
    """Generate consecutive YYYY-MM strings from start_ym to end_ym inclusive."""
    sy, sm = map(int, start_ym.split("-"))
    ey, em = map(int, end_ym.split("-"))
    months: list[str] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        months.append(f"{y:04d}-{m:02d}")
        m += 1
        if m > 12:
            m = 1
            y += 1
    return months


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest of a file."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def derive_order_snapshot(order_row: dict[str, str], batch_start: datetime, batch_end: datetime) -> tuple[dict[str, str] | None, list[dict[str, str]]]:
    """Derive a point-in-time order snapshot and order events known in [batch_start, batch_end].

    Guarantees zero future leakage: timestamps strictly after batch_end are masked,
    and order_status is derived from timestamps known as of batch_end (with explicit
    assumption for canceled/unavailable orders that lack a cancellation timestamp).
    """
    purchase = parse_dt(order_row.get("order_purchase_timestamp"))
    if purchase is None or purchase > batch_end:
        return None, []

    approved = parse_dt(order_row.get("order_approved_at"))
    carrier = parse_dt(order_row.get("order_delivered_carrier_date"))
    delivered = parse_dt(order_row.get("order_delivered_customer_date"))
    raw_status = (order_row.get("order_status") or "").strip()

    vis_approved = order_row["order_approved_at"] if (approved and approved <= batch_end) else ""
    vis_carrier = order_row["order_delivered_carrier_date"] if (carrier and carrier <= batch_end) else ""
    vis_delivered = order_row["order_delivered_customer_date"] if (delivered and delivered <= batch_end) else ""

    if vis_delivered:
        derived_status = "delivered"
    elif vis_carrier:
        derived_status = "shipped"
    elif vis_approved:
        derived_status = "approved"
    else:
        derived_status = "created"

    known_dates = [t for t in (purchase, approved, carrier, delivered) if t is not None]
    last_known_ts = max(known_dates)

    # Documented simulation assumption for statuses without dedicated timestamps
    terminal_reveal_ts: datetime | None = None
    if raw_status in ("canceled", "unavailable"):
        if batch_end >= last_known_ts:
            derived_status = raw_status
            terminal_reveal_ts = last_known_ts
    elif raw_status in ("invoiced", "processing"):
        stage_ts = approved or purchase
        if batch_end >= stage_ts and not vis_carrier and not vis_delivered:
            derived_status = raw_status
            terminal_reveal_ts = stage_ts

    events: list[dict[str, str]] = []
    if batch_start <= purchase <= batch_end:
        events.append({
            "order_id": order_row["order_id"],
            "event_type": "purchased",
            "event_timestamp": order_row["order_purchase_timestamp"],
            "derived_status": "created",
        })
    if approved and batch_start <= approved <= batch_end:
        events.append({
            "order_id": order_row["order_id"],
            "event_type": "approved",
            "event_timestamp": order_row["order_approved_at"],
            "derived_status": "approved",
        })
    if carrier and batch_start <= carrier <= batch_end:
        events.append({
            "order_id": order_row["order_id"],
            "event_type": "handed_to_carrier",
            "event_timestamp": order_row["order_delivered_carrier_date"],
            "derived_status": "shipped",
        })
    if delivered and batch_start <= delivered <= batch_end:
        events.append({
            "order_id": order_row["order_id"],
            "event_type": "delivered",
            "event_timestamp": order_row["order_delivered_customer_date"],
            "derived_status": "delivered",
        })
    if terminal_reveal_ts and batch_start <= terminal_reveal_ts <= batch_end and raw_status in ("canceled", "unavailable", "invoiced", "processing"):
        events.append({
            "order_id": order_row["order_id"],
            "event_type": f"status_{raw_status}_assumed",
            "event_timestamp": terminal_reveal_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "derived_status": derived_status,
        })

    if not events:
        return None, []

    snapshot = {
        "order_id": order_row["order_id"],
        "customer_id": order_row["customer_id"],
        "order_status": derived_status,
        "order_purchase_timestamp": order_row["order_purchase_timestamp"],
        "order_approved_at": vis_approved,
        "order_delivered_carrier_date": vis_carrier,
        "order_delivered_customer_date": vis_delivered,
        "order_estimated_delivery_date": order_row.get("order_estimated_delivery_date", ""),
    }
    return snapshot, events


def derive_review_snapshot(review_row: dict[str, str], batch_start: datetime, batch_end: datetime) -> dict[str, str] | None:
    """Emit a review row in its creation month or answer-update month without leaking future answers."""
    created = parse_dt(review_row.get("review_creation_date"))
    if created is None or created > batch_end:
        return None
    answered = parse_dt(review_row.get("review_answer_timestamp"))
    created_in_batch = batch_start <= created <= batch_end
    answered_in_batch = answered is not None and batch_start <= answered <= batch_end

    if not (created_in_batch or answered_in_batch):
        return None

    vis_answer = review_row["review_answer_timestamp"] if (answered and answered <= batch_end) else ""
    return {
        "review_id": review_row["review_id"],
        "order_id": review_row["order_id"],
        "review_score": review_row["review_score"],
        "review_comment_title": review_row.get("review_comment_title", ""),
        "review_comment_message": review_row.get("review_comment_message", ""),
        "review_creation_date": review_row.get("review_creation_date", ""),
        "review_answer_timestamp": vis_answer,
    }


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _write_csv(path: Path, columns: tuple[str, ...], rows: list[dict[str, str]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def _count_csv_rows(path: Path) -> int:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        next(reader, None)
        return sum(1 for _ in reader)


def _link_or_copy(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    try:
        os.link(src, dst)
    except OSError:
        shutil.copy2(src, dst)


@dataclass(frozen=True)
class ReplaySummary:
    batches_generated: list[str]
    landing_dir: Path


def generate_batches(
    source_dir: Path,
    landing_dir: Path,
    months_filter: list[str] | None = None,
) -> ReplaySummary:
    """Generate monthly replay landing directories + manifest.json files from source CSVs."""
    orders = _read_csv(source_dir / TABLE_CONTRACTS["orders"].source_filename)
    items = _read_csv(source_dir / TABLE_CONTRACTS["order_items"].source_filename)
    payments = _read_csv(source_dir / TABLE_CONTRACTS["order_payments"].source_filename)
    reviews = _read_csv(source_dir / TABLE_CONTRACTS["order_reviews"].source_filename)
    customers = _read_csv(source_dir / TABLE_CONTRACTS["customers"].source_filename)

    items_by_order: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in items:
        items_by_order[row["order_id"]].append(row)

    payments_by_order: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in payments:
        payments_by_order[row["order_id"]].append(row)

    customers_by_id: dict[str, dict[str, str]] = {r["customer_id"]: r for r in customers}

    all_months: set[str] = set()
    order_purchase_month: dict[str, str] = {}
    for row in orders:
        p = parse_dt(row.get("order_purchase_timestamp"))
        if p:
            ym = p.strftime("%Y-%m")
            order_purchase_month[row["order_id"]] = ym
            all_months.add(ym)
        for col in ("order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"):
            dt = parse_dt(row.get(col))
            if dt:
                all_months.add(dt.strftime("%Y-%m"))
    for row in reviews:
        for col in ("review_creation_date", "review_answer_timestamp"):
            dt = parse_dt(row.get(col))
            if dt:
                all_months.add(dt.strftime("%Y-%m"))

    if not all_months:
        return ReplaySummary(batches_generated=[], landing_dir=landing_dir)

    ordered_months = iter_months(min(all_months), max(all_months))
    if months_filter:
        filter_set = set(months_filter)
        ordered_months = [m for m in ordered_months if m in filter_set]

    # Pre-compute reference file hashes & row counts once
    ref_stage_dir = landing_dir / "_reference"
    ref_stage_dir.mkdir(parents=True, exist_ok=True)
    ref_meta: dict[str, tuple[Path, str, int]] = {}
    for tbl, contract in TABLE_CONTRACTS.items():
        if contract.is_reference:
            src_path = source_dir / contract.source_filename
            stage_path = ref_stage_dir / contract.source_filename
            # Normalize to UTF-8 without BOM for consistent checksums
            if not stage_path.exists() or stage_path.stat().st_mtime < src_path.stat().st_mtime:
                rows = _read_csv(src_path)
                _write_csv(stage_path, contract.columns, rows)
            ref_meta[tbl] = (stage_path, sha256_file(stage_path), _count_csv_rows(stage_path))

    generated: list[str] = []
    for batch_id in ordered_months:
        batch_start, batch_end = month_bounds(batch_id)
        batch_dir = landing_dir / batch_id
        batch_dir.mkdir(parents=True, exist_ok=True)

        batch_orders: list[dict[str, str]] = []
        batch_events: list[dict[str, str]] = []
        batch_items: list[dict[str, str]] = []
        batch_payments: list[dict[str, str]] = []
        batch_customers: list[dict[str, str]] = []

        for order_row in orders:
            snap, evs = derive_order_snapshot(order_row, batch_start, batch_end)
            if snap is not None:
                batch_orders.append(snap)
                batch_events.extend(evs)

            if order_purchase_month.get(order_row["order_id"]) == batch_id:
                oid = order_row["order_id"]
                batch_items.extend(items_by_order.get(oid, []))
                batch_payments.extend(payments_by_order.get(oid, []))
                cust = customers_by_id.get(order_row["customer_id"])
                if cust:
                    batch_customers.append(cust)

        batch_reviews: list[dict[str, str]] = []
        for rev_row in reviews:
            rev_snap = derive_review_snapshot(rev_row, batch_start, batch_end)
            if rev_snap is not None:
                batch_reviews.append(rev_snap)

        transactional_rows = {
            "orders": batch_orders,
            "order_events": batch_events,
            "order_items": batch_items,
            "order_payments": batch_payments,
            "order_reviews": batch_reviews,
            "customers": batch_customers,
        }

        manifest_files: dict[str, dict] = {}
        for tbl, contract in TABLE_CONTRACTS.items():
            out_path = batch_dir / contract.source_filename
            if contract.is_reference:
                stage_path, ref_sha, ref_count = ref_meta[tbl]
                _link_or_copy(stage_path, out_path)
                manifest_files[tbl] = {
                    "filename": contract.source_filename,
                    "row_count": ref_count,
                    "sha256": ref_sha,
                    "is_reference": True,
                }
            else:
                row_count = _write_csv(out_path, contract.columns, transactional_rows[tbl])
                manifest_files[tbl] = {
                    "filename": contract.source_filename,
                    "row_count": row_count,
                    "sha256": sha256_file(out_path),
                    "is_reference": False,
                }

        manifest_core = {
            "batch_id": batch_id,
            "batch_end": batch_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "files": manifest_files,
        }
        manifest_sha = hashlib.sha256(
            json.dumps(manifest_core, sort_keys=True).encode("utf-8")
        ).hexdigest()
        manifest_payload = {
            **manifest_core,
            "manifest_sha256": manifest_sha,
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        (batch_dir / "manifest.json").write_text(
            json.dumps(manifest_payload, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        generated.append(batch_id)

    return ReplaySummary(batches_generated=generated, landing_dir=landing_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate monthly Olist replay batches.")
    parser.add_argument("--source", type=Path, default=get_data_dir() / "raw")
    parser.add_argument("--landing", type=Path, default=get_data_dir() / "landing")
    parser.add_argument("--months", nargs="*", help="Optional list of YYYY-MM batches to generate")
    args = parser.parse_args()

    summary = generate_batches(args.source, args.landing, args.months)
    print(f"Generated {len(summary.batches_generated)} batches in {summary.landing_dir}: {summary.batches_generated[:3]} ... {summary.batches_generated[-3:]}")


if __name__ == "__main__":
    main()
