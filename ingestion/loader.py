"""Transactional, idempotent, manifest-verified raw batch loader."""

from __future__ import annotations

import argparse
import csv
import io
import json
from dataclasses import dataclass
from pathlib import Path

import psycopg

from ingestion.config import TABLE_CONTRACTS
from ingestion.db import ensure_raw_and_audit_schema, get_connection, track_pipeline_run
from ingestion.replay import sha256_file


class BatchValidationError(Exception):
    """Raised when a batch fails manifest, file, or schema contract checks."""


class ChecksumConflictError(BatchValidationError):
    """Raised when an existing batch_id is reloaded with a modified manifest checksum."""


@dataclass(frozen=True)
class LoadResult:
    batch_id: str
    status: str  # 'loaded' | 'skipped'
    rows_read: int
    rows_loaded: int


def verify_batch_manifest(batch_dir: Path) -> dict:
    """Validate manifest.json presence, file existence, CSV headers, row counts, and SHA-256 digests."""
    manifest_path = batch_dir / "manifest.json"
    if not manifest_path.exists():
        raise BatchValidationError(f"Missing manifest.json in {batch_dir}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files = manifest.get("files", {})

    for tbl, contract in TABLE_CONTRACTS.items():
        if tbl not in files:
            raise BatchValidationError(f"Manifest missing entry for table '{tbl}' in {batch_dir}")
        entry = files[tbl]
        file_path = batch_dir / entry["filename"]
        if not file_path.exists():
            raise BatchValidationError(f"Missing batch file {file_path}")

        actual_sha = sha256_file(file_path)
        if actual_sha != entry["sha256"]:
            raise BatchValidationError(
                f"Checksum mismatch for {file_path.name}: expected {entry['sha256']}, got {actual_sha}"
            )

        with file_path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header is None or tuple(header) != contract.columns:
                raise BatchValidationError(
                    f"Schema mismatch for {file_path.name}: expected {contract.columns}, got {tuple(header or ())}"
                )
            actual_rows = sum(1 for _ in reader)
            if actual_rows != entry["row_count"]:
                raise BatchValidationError(
                    f"Row count mismatch for {file_path.name}: manifest={entry['row_count']}, actual={actual_rows}"
                )

    return manifest


def _copy_csv_to_raw(
    cur: psycopg.Cursor,
    table_name: str,
    columns: tuple[str, ...],
    file_path: Path,
    batch_id: str,
) -> int:
    """Stream CSV rows with lineage columns into raw.<table_name> via PostgreSQL COPY."""
    target_cols = list(columns) + ["_batch_id", "_source_file", "_record_position"]
    copy_sql = (
        f"COPY raw.{table_name} ({', '.join(target_cols)}) "
        "FROM STDIN WITH (FORMAT csv)"
    )

    loaded = 0
    buf = io.StringIO()
    writer = csv.writer(buf)

    with file_path.open("r", encoding="utf-8-sig", newline="") as src:
        reader = csv.reader(src)
        next(reader, None)  # skip header
        with cur.copy(copy_sql) as copy:
            for pos, row in enumerate(reader, start=1):
                writer.writerow(row + [batch_id, file_path.name, str(pos)])
                loaded += 1
                if loaded % 5000 == 0:
                    copy.write(buf.getvalue())
                    buf.seek(0)
                    buf.truncate(0)
            if buf.tell() > 0:
                copy.write(buf.getvalue())

    return loaded


def load_batch(
    conn: psycopg.Connection,
    batch_dir: Path,
    dag_id: str = "manual",
    task_id: str = "load_raw",
    simulate_failure_table: str | None = None,
) -> LoadResult:
    """Verify and atomically load a single monthly batch into raw.* tables."""
    ensure_raw_and_audit_schema(conn)
    manifest = verify_batch_manifest(batch_dir)
    batch_id = manifest["batch_id"]
    manifest_sha = manifest["manifest_sha256"]

    with track_pipeline_run(conn, dag_id=dag_id, task_id=task_id, batch_id=batch_id) as run_metrics:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT manifest_sha256, status FROM audit.audit_batches WHERE batch_id = %s",
                (batch_id,),
            )
            existing = cur.fetchone()

        if existing is not None:
            existing_sha, existing_status = existing
            if existing_status == "succeeded":
                if existing_sha == manifest_sha:
                    run_metrics["status"] = "skipped"
                    return LoadResult(batch_id=batch_id, status="skipped", rows_read=0, rows_loaded=0)
                raise ChecksumConflictError(
                    f"Batch {batch_id} already loaded with manifest {existing_sha}, "
                    f"refusing modified manifest {manifest_sha}"
                )

        # Single-transaction atomic load
        total_read = 0
        total_loaded = 0
        with conn.transaction():
            with conn.cursor() as cur:
                # If retrying a previously failed batch record, clear any failed audit metadata
                cur.execute("DELETE FROM audit.audit_batches WHERE batch_id = %s AND status != 'succeeded'", (batch_id,))
                cur.execute(
                    """
                    INSERT INTO audit.audit_batches (batch_id, batch_end, manifest_sha256, status)
                    VALUES (%s, %s, %s, 'running')
                    """,
                    (batch_id, manifest["batch_end"], manifest_sha),
                )

                for tbl, contract in TABLE_CONTRACTS.items():
                    entry = manifest["files"][tbl]
                    row_count = int(entry["row_count"])
                    file_sha = entry["sha256"]
                    total_read += row_count

                    if simulate_failure_table == tbl:
                        raise RuntimeError(f"Simulated mid-load failure at table '{tbl}'")

                    # For static reference snapshots, skip duplicate copies if identical file_sha256 already succeeded
                    skipped_ref = False
                    rows_loaded = 0
                    if contract.is_reference:
                        cur.execute(
                            """
                            SELECT 1
                            FROM audit.audit_batch_files f
                            JOIN audit.audit_batches b ON b.batch_id = f.batch_id
                            WHERE f.table_name = %s
                              AND f.file_sha256 = %s
                              AND f.skipped_unchanged = FALSE
                              AND b.status = 'succeeded'
                            LIMIT 1
                            """,
                            (tbl, file_sha),
                        )
                        if cur.fetchone() is not None:
                            skipped_ref = True

                    if not skipped_ref and row_count > 0:
                        rows_loaded = _copy_csv_to_raw(
                            cur=cur,
                            table_name=tbl,
                            columns=contract.columns,
                            file_path=batch_dir / entry["filename"],
                            batch_id=batch_id,
                        )
                        total_loaded += rows_loaded

                    cur.execute(
                        """
                        INSERT INTO audit.audit_batch_files (
                            batch_id, table_name, filename, file_sha256, row_count,
                            rows_loaded, is_reference, skipped_unchanged
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            batch_id,
                            tbl,
                            entry["filename"],
                            file_sha,
                            row_count,
                            rows_loaded,
                            contract.is_reference,
                            skipped_ref,
                        ),
                    )

                cur.execute(
                    """
                    UPDATE audit.audit_batches
                    SET status = 'succeeded', total_rows_loaded = %s, updated_at = NOW()
                    WHERE batch_id = %s
                    """,
                    (total_loaded, batch_id),
                )

        run_metrics["rows_read"] = total_read
        run_metrics["rows_loaded"] = total_loaded
        return LoadResult(
            batch_id=batch_id,
            status="loaded",
            rows_read=total_read,
            rows_loaded=total_loaded,
        )


def list_landing_batches(landing_dir: Path) -> list[Path]:
    """Return sorted monthly batch directories inside landing_dir."""
    if not landing_dir.exists():
        return []
    return sorted(
        p for p in landing_dir.iterdir()
        if p.is_dir() and not p.name.startswith("_") and (p / "manifest.json").exists()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Load monthly landing batches into PostgreSQL raw schema.")
    parser.add_argument("--landing", type=Path, required=True)
    parser.add_argument("--batch", help="Specific YYYY-MM batch to load")
    parser.add_argument("--all", action="store_true", help="Load all landing batches in chronological order")
    parser.add_argument("--start-month", help="Inclusive start YYYY-MM for range load")
    parser.add_argument("--end-month", help="Inclusive end YYYY-MM for range load")
    args = parser.parse_args()

    with get_connection() as conn:
        if args.batch:
            res = load_batch(conn, args.landing / args.batch)
            print(f"{res.batch_id}: {res.status} (read={res.rows_read}, loaded={res.rows_loaded})")
            return

        batches = list_landing_batches(args.landing)
        if args.start_month:
            batches = [b for b in batches if b.name >= args.start_month]
        if args.end_month:
            batches = [b for b in batches if b.name <= args.end_month]
        if not args.all and not args.start_month and not args.end_month:
            raise SystemExit("Specify --batch YYYY-MM, --all, or --start-month/--end-month.")

        for bdir in batches:
            res = load_batch(conn, bdir)
            print(f"{res.batch_id}: {res.status} (read={res.rows_read}, loaded={res.rows_loaded})")


if __name__ == "__main__":
    main()
