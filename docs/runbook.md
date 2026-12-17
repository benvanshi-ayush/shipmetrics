# ShipMetrics Operational Runbook

## 1. Missing Batch File or Missing `manifest.json`
**Symptom:** `check_manifest` or `load_batch` fails with `BatchValidationError: Missing manifest.json` or `Missing batch file`.
1. Inspect `data/landing/<YYYY-MM>/` and verify all 10 CSV files + `manifest.json` exist.
2. If the landing batch was not generated or is incomplete, regenerate it safely:
   ```powershell
   .\.venv\Scripts\python.exe -m ingestion.replay --source data/raw --landing data/landing --months <YYYY-MM>
   ```
3. Clear and retry the failed Airflow task (or rerun `python -m ingestion.loader --landing data/landing --batch <YYYY-MM>`).

## 2. Schema Change or Contract Mismatch
**Symptom:** `BatchValidationError: Schema mismatch for <file>.csv`.
1. Compare the incoming CSV header against `TABLE_CONTRACTS` in [ingestion/config.py](file:///c:/Users/ASUS/OneDrive/Desktop/ShipMetrics/ingestion/config.py).
2. If intentional upstream schema evolution:
   - Update `TABLE_CONTRACTS` and `sql/ddl/01_raw_and_audit.sql` (adding nullable columns via `ALTER TABLE raw.<table> ADD COLUMN IF NOT EXISTS ...`).
   - Update the corresponding dbt staging model in `dbt/models/staging/` and schema tests.
   - Run `pytest` and `dbt build` before re-enabling the DAG.
3. If unintentional file corruption, replace the landing file from source and regenerate `manifest.json`.

## 3. Checksum Conflict on Existing Batch
**Symptom:** `ChecksumConflictError: Batch <YYYY-MM> already loaded with manifest ...`.
- This is a protective guard against silent mutation of historical batches.
- Confirm whether the file change is legitimate. Never overwrite an existing `raw` batch silently; if an intentional correction is required, follow the documented purge-and-backfill procedure for that `batch_id`.

## 4. Failed dbt Test (Dashboard Protection)
**Symptom:** `test_dbt` fails in Airflow.
- **Impact:** `publish` does **not** execute; `marts.*` keeps the last known good version for Metabase (`metabase_ro`).
- **Triage:**
  1. Check Airflow task log for `test_dbt` or run `dbt test --profiles-dir . --vars '{"marts_schema": "marts_build"}'` inside `dbt/`.
  2. Query `audit.quarantine_records` and `audit.data_warnings` for the failing `batch_id`.
  3. Fix the SQL model or bad upstream batch, then rerun `build_dbt >> test_dbt >> publish`.

## 5. Safe Rerun of a Batch
Because `audit.audit_batches` records `manifest_sha256` and every `raw.*` table is keyed by `(_batch_id, _record_position)`:
```powershell
.\.venv\Scripts\python.exe -m ingestion.loader --landing data/landing --batch <YYYY-MM>
.\.venv\Scripts\python.exe -m ingestion.validator --batch <YYYY-MM>
```
If the batch already succeeded with the same checksum, `load_batch` skips cleanly with zero duplicate rows.

## 6. Backfill Any Range of Months
To backfill or replay a month range end-to-end (load → validate → dbt run/test → atomic publish):
```powershell
.\.venv\Scripts\python.exe -m ingestion.backfill --start-month 2017-01 --end-month 2017-06
```
Add `--regenerate` if landing CSVs also need to be rebuilt from `data/raw/`.

## 7. Backup and Restore
Create a compressed logical backup of the `shipmetrics` warehouse:
```powershell
mkdir backups -ErrorAction SilentlyContinue
docker exec shipmetrics-postgres pg_dump -U shipmetrics_admin -Fc shipmetrics > backups/shipmetrics_backup.dump
```
Test restore into a verification database:
```powershell
docker exec shipmetrics-postgres createdb -U shipmetrics_admin shipmetrics_restore_test
Get-Content backups/shipmetrics_backup.dump -Encoding Byte -ReadCount 0 | Out-Null
```
Or stream directly inside the container:
```powershell
docker exec -i shipmetrics-postgres pg_restore -U shipmetrics_admin -d shipmetrics_restore_test < backups/shipmetrics_backup.dump
docker exec shipmetrics-postgres psql -U shipmetrics_admin -d shipmetrics_restore_test -c "SELECT COUNT(*) FROM marts.fact_orders;"
docker exec shipmetrics-postgres dropdb -U shipmetrics_admin shipmetrics_restore_test
```
