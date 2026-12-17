"""Backfill CLI for loading, validating, and transforming any range of monthly batches."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

from ingestion.config import PROJECT_ROOT, get_data_dir
from ingestion.db import get_connection
from ingestion.loader import list_landing_batches, load_batch
from ingestion.publish import publish_marts
from ingestion.replay import generate_batches, iter_months
from ingestion.validator import validate_batch


def run_backfill(
    start_month: str,
    end_month: str,
    source_dir: Path | None = None,
    landing_dir: Path | None = None,
    regenerate: bool = False,
) -> list[str]:
    """Load and validate a range of monthly batches, then build, test, and atomically publish dbt."""
    data_dir = get_data_dir()
    src = source_dir or (data_dir / "raw")
    landing = landing_dir or (data_dir / "landing")
    months = iter_months(start_month, end_month)

    if regenerate:
        generate_batches(src, landing, months_filter=months)

    available = {p.name: p for p in list_landing_batches(landing)}
    missing = [m for m in months if m not in available]
    if missing:
        raise FileNotFoundError(f"Missing landing batches for backfill: {missing}")

    with get_connection() as conn:
        for batch_id in months:
            res = load_batch(conn, available[batch_id], dag_id="backfill_cli", task_id="load_raw")
            val = validate_batch(conn, batch_id, dag_id="backfill_cli", task_id="validate_batch")
            print(f"[{batch_id}] load={res.status} (rows={res.rows_loaded}), quarantined={val.quarantined_rows}, warnings={val.warnings_logged}")

    dbt_bin = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if not dbt_bin.exists():
        dbt_bin = Path("dbt")

    dbt_dir = PROJECT_ROOT / "dbt"
    vars_arg = '{"marts_schema": "marts_build"}'
    subprocess.run([str(dbt_bin), "run", "--profiles-dir", ".", "--vars", vars_arg], cwd=dbt_dir, check=True)
    subprocess.run([str(dbt_bin), "test", "--profiles-dir", ".", "--vars", vars_arg], cwd=dbt_dir, check=True)
    publish_marts(source_schema="marts_build", target_schema="marts", batch_id=end_month, dag_id="backfill_cli")
    return months


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill a range of monthly ShipMetrics batches.")
    parser.add_argument("--start-month", required=True, help="Start YYYY-MM (inclusive)")
    parser.add_argument("--end-month", required=True, help="End YYYY-MM (inclusive)")
    parser.add_argument("--regenerate", action="store_true", help="Regenerate landing files from raw CSVs first")
    args = parser.parse_args()

    processed = run_backfill(args.start_month, args.end_month, regenerate=args.regenerate)
    print(f"Backfill completed successfully for {len(processed)} months: {processed[0]} .. {processed[-1]}")


if __name__ == "__main__":
    main()
