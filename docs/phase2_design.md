# Phase 2: Architecture, Data Model, Data Contracts & Decision Log

## 1. End-to-End Architecture

```mermaid
flowchart LR
  SRC["Source CSVs (9 Olist files)"] --> REP["Replay Generator (Python)"]
  REP --> LND["Landing: data/landing/YYYY-MM/ + manifest.json"]
  LND --> VAL["Pre-load Contract & Manifest Check"]
  VAL -->|"Missing file / Schema mismatch / Checksum conflict"| BLK["Fail Loudly (Block Run)"]
  LND --> RAW["PostgreSQL raw.* (Append-only, keyed by batch_id + record_pos)"]
  RAW --> QCHK["Validation Engine (Python / SQL)"]
  QCHK -->|"Bad record"| QRN["PostgreSQL audit.quarantine_records"]
  QCHK -->|"Valid rows"| STG["dbt staging.* (Latest valid version per business key)"]
  STG --> MRT["dbt marts.* (Star schema + mart_route_priority)"]
  MRT --> MB["Metabase Dashboard (read-only user metabase_ro)"]
  AF["Apache Airflow (LocalExecutor)"] -.orchestrates.-> REP
  AF -.-> VAL
  AF -.-> RAW
  AF -.-> QCHK
  AF -.-> STG
  AF -.-> MRT
```

### Schemas in PostgreSQL (`shipmetrics` warehouse database)
- `raw`: Append-only batch tables mirroring CSV headers plus lineage columns (`_batch_id`, `_source_file`, `_record_position`, `_loaded_at`).
- `audit`: Operational tables (`audit_pipeline_runs`, `audit_batches`, `quarantine_records`, `data_warnings`).
- `staging` (dbt views/tables): Typed, cleaned, deduplicated latest valid version per business key (`stg_orders`, `stg_order_items`, `stg_order_payments`, `stg_order_reviews`, `stg_customers`, `stg_sellers`, `stg_products`, `stg_geolocation`, `stg_category_translation`).
- `marts` (dbt tables, published atomically / tested before exposure): `fact_orders`, `fact_order_items`, `dim_customer`, `dim_seller`, `dim_product`, `dim_date`, `mart_route_priority`, `mart_open_overdue_orders`, `mart_pipeline_health`.

---

## 2. Table Grains & Warehouse Model

| Table | Schema | Grain (One row per…) | Key Notes |
|---|---|---|---|
| `fact_orders` | `marts` | `order_id` | Pre-aggregates items (`item_count`, `seller_count`, `is_multi_seller`, `items_price_total`, `freight_total`, `min_shipping_limit_date`), payments (`payment_total`, `payment_count`, `primary_payment_type`), and reviews (`review_count`, `avg_review_score`, `latest_review_score`) **before** joining. Computes `is_late_delivery`, `is_late_seller_handover`, `transit_days`, `is_open_overdue`. |
| `fact_order_items` | `marts` | `(order_id, order_item_id)` | Item-level pricing, freight, `product_id`, `seller_id`, `shipping_limit_date`, and order-level timestamps joined cleanly at item grain. |
| `dim_customer` | `marts` | `customer_id` | Order-level customer ID (1:1 with orders), preserving `customer_unique_id` for repeat-buyer queries, city, state, zip prefix, and centroid lat/lng. |
| `dim_seller` | `marts` | `seller_id` | Seller city, state, zip prefix, and centroid lat/lng. |
| `dim_product` | `marts` | `product_id` | Fixes source typos (`product_name_length`, `product_description_length`), joins English category translation with Portuguese fallback (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos` handled cleanly). |
| `dim_date` | `marts` | `date_day` | Calendar dimension covering min-to-max dataset dates (`2016-09-01` to `2018-12-31`): year, quarter, month, week, day_of_week, is_weekend. |
| `mart_route_priority` | `marts` | `(seller_state, customer_state, evaluation_window)` | Route rankings across explicit evaluation windows (`full_history`, `baseline_2017_h2`, `holdout_2018_h1`, etc.). Excludes multi-seller orders (`seller_count > 1`) and tracks `excluded_multi_seller_orders` in route metadata/health view. |
| `mart_open_overdue_orders` | `marts` | `order_id` | Open (non-delivered, non-canceled) orders whose `order_estimated_delivery_date` is earlier than the batch cutoff date (`as_of_date`), so uncompleted late orders are never silently ignored. |
| `audit_pipeline_runs` | `audit` | `run_id` | Task/batch run telemetry: `run_id`, `dag_id`, `task_id`, `batch_id`, `status`, `rows_read`, `rows_loaded`, `rows_quarantined`, `duration_seconds`, `started_at`, `finished_at`, `error_message`. |

---

## 3. Replay & Incremental Loading Rules

1. **Monthly Batch Partitioning (`YYYY-MM`, e.g., `2016-09` .. `2018-10`):**
   - Each batch represents the state of orders & reviews known as of `batch_end = last second of month YYYY-MM`.
   - **Order snapshot selection & status derivation (zero future leakage):**
     - An order appears in batch `M` if `order_purchase_timestamp <= batch_end` **and** its derived/known state changed in month `M` (new purchase in `M`, approval in `M`, carrier handover in `M`, delivery in `M`, or terminal cancellation/unavailable assignment in `M`).
     - Columns not yet occurred as of `batch_end` (`order_approved_at > batch_end`, `order_delivered_carrier_date > batch_end`, `order_delivered_customer_date > batch_end`) are masked to `NULL` in that batch's CSV.
     - Derived `order_status` as of `batch_end`:
       - If `order_delivered_customer_date <= batch_end`: `'delivered'`
       - Else if `order_delivered_carrier_date <= batch_end`: `'shipped'`
       - Else if `order_approved_at <= batch_end`: `'approved'`
       - Else: `'created'`
       - **Assumption (Canceled / Unavailable):** Because Olist has no cancellation timestamp, orders whose final status is `'canceled'` or `'unavailable'` reveal that terminal status once `batch_end >= GREATEST(purchase, approved, carrier, delivered)`. For `'invoiced'` / `'processing'` without a later delivery, the status is revealed in the month of `COALESCE(order_approved_at, order_purchase_timestamp)`.
   - **Child entities:**
     - `order_items` and `order_payments` arrive in the order's purchase month (`order_purchase_timestamp` in `M`).
     - `order_reviews` arrive in the month of `review_creation_date` (`YYYY-MM` of `review_creation_date`), and `review_answer_timestamp` is masked to `NULL` if `review_answer_timestamp > batch_end` (appearing as an update in the answer month if answered later).
   - **Reference tables** (`customers` for orders in `M`, plus full snapshots of `sellers`, `products`, `geolocation`, `category_translation`) are emitted with each batch manifest so every batch is self-contained.
2. **Manifest & Checksum Contract (`manifest.json`):**
   - Stores `batch_id`, `batch_end`, `generated_at`, and per-file `filename`, `row_count`, `sha256`.
   - Loading an existing `batch_id` with an **identical manifest checksum** is skipped cleanly (**idempotent**).
   - Loading an existing `batch_id` where any file checksum differs **fails loudly** (prevents silent data drift).
   - Transactional load: all files for a batch load inside **one PostgreSQL transaction** (`BEGIN ... COMMIT`, `ROLLBACK` on any failure).
3. **Deduplication & Backfill Equivalence:**
   - `raw.*` is append-only keyed by `(_batch_id, _record_position)`.
   - `staging.*` optionally accepts a dbt variable `as_of_batch` (default: latest loaded batch) to filter `_batch_id <= var('as_of_batch')`, then picks the latest valid record per business key ordered by `_batch_id DESC, _loaded_at DESC, _record_position DESC`.
   - Consequently, running batches `M1..Mn` sequentially produces the exact same `staging` and `marts` state as a single backfill load up to `Mn`.

---

## 4. Data Contracts & Quality Rules

### A. Block the Run (Fail Pipeline Immediately)
1. Missing expected file in batch landing directory or `manifest.json` absent.
2. Header/column schema mismatch against the table contract.
3. Manifest SHA-256 checksum conflict on an already-loaded `batch_id`.
4. Duplicate business keys in `marts` (`fact_orders.order_id`, `fact_order_items.(order_id, order_item_id)`, `dim_*` PKs, `mart_route_priority` composite PK).

### B. Quarantine (`audit.quarantine_records` with `reason_code` & raw payload JSONB)
Records failing row-level contracts are written to `audit.quarantine_records` and excluded from `staging` valid views (never silently dropped):
1. `MISSING_KEY`: Null/empty `order_id`, `customer_id`, `seller_id`, `product_id`, or `review_id`.
2. `INVALID_REVIEW_SCORE`: `review_score` not an integer in `1..5`.
3. `NEGATIVE_PRICE_OR_FREIGHT`: `price < 0` (or `price <= 0` for items) or `freight_value < 0`, or `payment_value < 0`.
4. `IMPOSSIBLE_TIMESTAMP_ORDER`:
   - `order_delivered_carrier_date < order_purchase_timestamp`
   - `order_delivered_customer_date < order_delivered_carrier_date`
   - `order_delivered_customer_date < order_purchase_timestamp`
   - `order_approved_at < order_purchase_timestamp`

### C. Warn (Log to `audit.data_warnings`, Do Not Block or Discard)
1. `CARRIER_BEFORE_APPROVED`: `order_delivered_carrier_date < order_approved_at` (observed in 1,359 real Olist orders).
2. `MISSING_CATEGORY_OR_TRANSLATION`: Null `product_category_name` or unmapped translation (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`).
3. `DELIVERED_MISSING_TIMESTAMP`: `order_status = 'delivered'` with null `order_delivered_customer_date` (8 real orders; excluded from delivery-rate denominator, kept in order counts).
4. `ZERO_PAYMENT_VALUE`: `payment_value = 0` (9 real rows).
5. `UNUSUAL_BATCH_ROW_COUNT`: Batch row count deviates >50% from trailing 3-month median (excluding known ramp-up/tail months).

---

## 5. Metric Definitions (Exact SQL Semantics)

- **Late order:** `order_delivered_customer_date::date > order_estimated_delivery_date::date` (among `delivered` orders with both timestamps).
- **Late rate:** `COUNT(*) FILTER (WHERE is_late_delivery) / NULLIF(COUNT(*) FILTER (WHERE has_delivery_dates), 0)`.
- **Late seller handover:** `order_delivered_carrier_date > min_shipping_limit_date`.
- **Transit days:** `EXTRACT(EPOCH FROM (order_delivered_customer_date - order_delivered_carrier_date)) / 86400.0`.
- **Route:** `(seller_state, customer_state)` for single-seller orders (`seller_count = 1`). Multi-seller orders (`seller_count > 1`) are excluded from route attribution and counted separately.
- **Excess late orders:** `late_orders - (delivered_orders_with_dates * overall_late_rate)`.
- **Review penalty:** `avg_review_score_ontime - avg_review_score_late`.
- **Priority score:** `GREATEST(excess_late_orders, 0) * GREATEST(review_penalty, 0)`.
- **Minimum ranking eligibility:** `delivered_orders_with_dates >= 50 AND late_reviewed_orders >= 10 AND ontime_reviewed_orders >= 10` (plus sensitivity comparison columns/views for thresholds `30/5` and `100/20`).

---

## 6. Architectural Decision Log (ADRs)

| ID | Decision | Alternatives Rejected | Rationale |
|---|---|---|---|
| ADR-01 | Single PostgreSQL 16 instance with separate `shipmetrics` & `airflow` databases and `metabase_ro` read-only role | Separate Postgres container per service; DuckDB | Keeps laptop RAM low (~200 MB vs multiple DB instances) while maintaining full schema/user isolation (`N6`). |
| ADR-02 | Airflow `LocalExecutor` in a custom lean image bundling `dbt-postgres` & `ingestion` deps | CeleryExecutor + Redis; DockerOperator | Eliminates Redis + Celery worker memory overhead (~1.5 GB saved) and avoids Docker socket mounting quirks on Windows. |
| ADR-03 | Metabase behind Docker Compose `profile: ["ui"]` | Always-on Metabase container | Follows Section 8 memory risk mitigation: pipeline/CI run cleanly without Metabase overhead until dashboard inspection is needed. |
| ADR-04 | Append-only `raw` + `audit.quarantine_records` + dbt `staging` deduplication | Upserting directly into `raw` | Preserves raw immutability (`F2`, `N3`), guarantees idempotency (`N1`), and keeps backfill equivalence provable. |
| ADR-05 | Keep `carrier < approved` as warning; quarantine `carrier < purchase` and `delivered < carrier` | Quarantining all timestamp inversions | Phase 1 showed 1,359 legitimate orders have `carrier < approved` due to Olist approval timestamp batching; quarantining them would distort route metrics. |
