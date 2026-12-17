# ShipMetrics: E-Commerce Delivery Delay Data Platform

An automated, idempotent batch data engineering platform that replays historical marketplace orders in monthly batches, validates and quarantines malformed records, transforms data into a tested star-schema warehouse in PostgreSQL using dbt Core, orchestrates recovery-safe runs and backfills with Apache Airflow 3, and publishes ranked delivery problem routes for operations teams.

> **Honesty & Simulation Disclosure:** The underlying Olist dataset is historical and static (2016–2018). Monthly arrival is **simulated** by `ingestion/replay.py`, which masks future timestamps and derives point-in-time order statuses as of each month-end cutoff. Furthermore, the route **Priority Score** is an operational **prioritization rule**, not causal proof that late delivery alone caused low review scores.

---

## Architecture

```mermaid
flowchart LR
  A["Source CSVs (9 Olist files)"] --> B["Replay Generator (Python)"]
  B --> C["Landing: monthly CSVs + manifest.json"]
  C --> D["PostgreSQL raw.* (Append-only + lineage)"]
  D --> Q["Validator & Quarantine (audit.*)"]
  D --> E["dbt staging.* (Latest valid per key)"]
  E --> F["dbt marts.* (Star schema + mart_route_priority)"]
  F --> G["Metabase Dashboard (read-only metabase_ro)"]
  H["Apache Airflow 3 (LocalExecutor)"] -.orchestrates.-> B
  H -.-> D
  H -.-> Q
  H -.-> E
  H -.-> F
```

### Tech Stack (Pinned Versions)
- **Python 3.13** (`psycopg==3.3.10`, `python-dotenv==1.2.4`, `pytest==9.2.0`)
- **PostgreSQL 16.6** (`postgres:16.6-alpine`) — warehouse (`raw`, `audit`, `staging`, `marts`) + isolated `metabase_ro` read-only user
- **dbt Core 1.12.8** + **dbt-postgres 1.11.0** — SQL transformations, documentation, schema & reconciliation tests
- **Apache Airflow 3.4.1** (`LocalExecutor`) — scheduling, retries, backfills, atomic mart publishing
- **Metabase v0.65.8** (optional `ui` Docker Compose profile) — operations and pipeline health dashboard
- **GitHub Actions** — automated CI running `pytest` + synthetic end-to-end replay, load, validate, `dbt run`, `dbt test`, and publish

---

## Repository Layout

```text
airflow/dags/     # Airflow 3 DAG (shipmetrics_monthly_pipeline)
ingestion/        # Replay generator, manifest loader, validator, atomic publish, backfill, analytical check
dbt/              # dbt Core project (staging models, star-schema marts, 65 data/reconciliation tests)
sql/              # Idempotent DDL (raw & audit) and hand-SQL verification queries
tests/            # Unit & integration tests (replay, idempotency, quarantine, recovery, backfill equivalence)
docker/           # Custom Airflow + dbt image Dockerfile
docs/             # Phase 1 discovery, Phase 2 design & ADRs, runbook, Metabase guide
sample_data/      # Deterministic synthetic Olist-schema CSVs used by CI (no real Olist data committed)
```

---

## Quick Start (Fresh Clone)

### Prerequisites
- Docker Desktop (with Compose v2+)
- Python 3.13
- GNU Make (`make`)
- Kaggle Olist dataset (`olistbr/brazilian-ecommerce`) extracted into `data/raw/` *(only needed for full-dataset runs; CI & tests work with `sample_data/`)*

### 1. Setup Environment & Start Services
```powershell
make setup
make up
```
Verify services are healthy:
```powershell
make ps
```
- Airflow UI: `http://localhost:8080` (credentials in `.env`: `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`)
- Optional Metabase UI: `make ui-up` → `http://localhost:3000` (connect using `METABASE_RO_USER` / `METABASE_RO_PASSWORD`, see [docs/metabase_setup.md](docs/metabase_setup.md))

### 2. Generate Monthly Batches, Load, Validate & Transform
Using full Olist data in `data/raw/`:
```powershell
.\.venv\Scripts\python.exe -m ingestion.replay --source data/raw --landing data/landing
.\.venv\Scripts\python.exe -m ingestion.loader --landing data/landing --all
.\.venv\Scripts\python.exe -m ingestion.validator --all
cd dbt
..\.venv\Scripts\dbt.exe run --profiles-dir . --vars "{\"marts_schema\": \"marts_build\"}"
..\.venv\Scripts\dbt.exe test --profiles-dir . --vars "{\"marts_schema\": \"marts_build\"}"
cd ..
.\.venv\Scripts\python.exe -m ingestion.publish --source-schema marts_build --target-schema marts --batch 2018-10
```
Or backfill any month range in one command:
```powershell
.\.venv\Scripts\python.exe -m ingestion.backfill --start-month 2017-01 --end-month 2017-06
```

### 3. Run Automated Tests
```powershell
make test
```

---

## Key Engineering Decisions & Data Design

1. **Pre-aggregated joins (`fact_orders`):** Items, payments, and reviews are aggregated to `order_id` grain *before* joining to eliminate double counting (`assert_no_double_counting_in_fact_orders` verifies exact revenue match with `fact_order_items`).
2. **Idempotent, transactional ingestion:** Every batch has a SHA-256 `manifest.json`. Reloading an identical batch skips cleanly; reloading a modified batch under an existing `batch_id` fails loudly (`ChecksumConflictError`); mid-load failures roll back the transaction atomically.
3. **Quarantine vs. warning split:** Physically impossible timestamps (`carrier < purchase`, `delivered < carrier`) and invalid keys/scores/prices are quarantined into `audit.quarantine_records` with reason codes. `carrier < approved` (1,359 real Olist orders due to approval batching) is logged to `audit.data_warnings` without discarding legitimate orders.
4. **Atomic mart publishing:** Airflow builds and tests dbt models in `marts_build` first; `publish` swaps tables into `marts` only after all 65 dbt tests pass, protecting Metabase from broken builds.
5. **Why no Spark or Kafka?** The dataset is ~100k orders (~125 MB CSV). PostgreSQL + Python COPY + dbt runs end-to-end in seconds on a laptop; Spark/Kafka would add operational overhead without throughput benefit. For 100× scale (~10M orders), we would partition `raw`/`fact_*` by month, push COPY staging via Parquet/object storage, and swap PostgreSQL for a columnar warehouse (Snowflake/BigQuery/ClickHouse) while keeping the exact same dbt contracts and DAG structure.

---

## Measured Results (Olist Full Dataset: 26 Monthly Batches, `2016-09` – `2018-10`)

- **Raw orders loaded:** 99,441 unique `order_id`s across 26 monthly batches (`2016-09` to `2018-10`)
- **Quarantined order rows:** 226 raw rows (189 distinct `order_id`s with impossible timestamp ordering)
- **Valid modeled orders (`marts.fact_orders`):** 99,259 orders (`99,259 + 182 quarantined-only = 99,441` exact reconciliation)
- **Route attribution:** 95,030 single-seller delivered orders across 408 routes; 1,255 delivered multi-seller orders explicitly excluded and reported; 1,740 open overdue orders surfaced in `marts.mart_open_overdue_orders`
- **Top 3 Full-History Problem Routes (`delivered >= 50`, `>= 10` late & `>= 10` on-time reviews):**
  1. `SP -> RJ`: 8,034 delivered | 1,147 late (14.28%) | +595.87 excess late | 2.38 review penalty | **Priority Score: 1,415.97**
  2. `SP -> BA`: 2,276 delivered | 297 late (13.05%) | +140.87 excess late | 1.77 review penalty | **Priority Score: 249.56**
  3. `SP -> ES`: 1,439 delivered | 180 late (12.51%) | +81.29 excess late | 1.73 review penalty | **Priority Score: 140.49**
- **Holdout Analytical Check (`2016–2017` → `2018`):**
  - **10/10** routes in the Priority Score Top 10 remained above the 2018 platform late rate (7.85%), with a weighted 2018 late rate of **14.84%** (`1,358 / 9,150`).
  - By comparison, only **5/10** routes in a naive raw-late-count Top 10 stayed above 7.85% (weighted 2018 late rate **7.74%**, dominated by high-volume low-rate intra-state routes like `SP -> SP`).

---

## Documentation & Runbooks
- [Phase 1: Data Discovery & Dictionary](docs/phase1_discovery.md)
- [Phase 2: Architecture, Data Contracts & ADRs](docs/phase2_design.md)
- [Operational Runbook](docs/runbook.md)
- [Metabase Dashboard Setup & SQL](docs/metabase_setup.md)

---

## Data Credit & Licence
Source data: **Olist Brazilian E-Commerce Public Dataset** (`olistbr/brazilian-ecommerce` on Kaggle), licensed under **CC BY-NC-SA 4.0** (credit Olist, non-commercial, share-alike). Raw Olist CSVs are excluded from this repository via `.gitignore`.
