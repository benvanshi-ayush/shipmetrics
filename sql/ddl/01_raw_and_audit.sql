-- ShipMetrics Raw and Audit Schema DDL (Idempotent)

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- =====================================================================
-- Audit & Operational Tables
-- =====================================================================

CREATE TABLE IF NOT EXISTS audit.audit_batches (
    batch_id            TEXT PRIMARY KEY,
    batch_end           TIMESTAMPTZ NOT NULL,
    manifest_sha256     TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    total_rows_loaded   INTEGER NOT NULL DEFAULT 0,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.audit_batch_files (
    batch_id            TEXT NOT NULL REFERENCES audit.audit_batches(batch_id) ON DELETE CASCADE,
    table_name          TEXT NOT NULL,
    filename            TEXT NOT NULL,
    file_sha256         TEXT NOT NULL,
    row_count           INTEGER NOT NULL,
    rows_loaded         INTEGER NOT NULL,
    is_reference        BOOLEAN NOT NULL DEFAULT FALSE,
    skipped_unchanged   BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, table_name)
);

CREATE TABLE IF NOT EXISTS audit.audit_pipeline_runs (
    run_id              TEXT PRIMARY KEY,
    dag_id              TEXT NOT NULL,
    task_id             TEXT NOT NULL,
    batch_id            TEXT,
    status              TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'skipped', 'failed')),
    rows_read           INTEGER NOT NULL DEFAULT 0,
    rows_loaded         INTEGER NOT NULL DEFAULT 0,
    rows_quarantined    INTEGER NOT NULL DEFAULT 0,
    warnings_count      INTEGER NOT NULL DEFAULT 0,
    duration_seconds    NUMERIC(12, 3),
    error_message       TEXT,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit.quarantine_records (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    batch_id            TEXT NOT NULL,
    table_name          TEXT NOT NULL,
    business_key        TEXT,
    record_position     INTEGER,
    reason_code         TEXT NOT NULL,
    reason_detail       TEXT NOT NULL,
    raw_payload         JSONB NOT NULL,
    quarantined_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (batch_id, table_name, record_position, reason_code)
);

CREATE TABLE IF NOT EXISTS audit.data_warnings (
    warning_id          BIGSERIAL PRIMARY KEY,
    batch_id            TEXT NOT NULL,
    table_name          TEXT NOT NULL,
    warning_code        TEXT NOT NULL,
    warning_detail      TEXT NOT NULL,
    affected_rows       INTEGER NOT NULL DEFAULT 0,
    logged_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (batch_id, table_name, warning_code)
);

-- =====================================================================
-- Append-Only Raw Tables (Text-typed source columns + lineage metadata)
-- =====================================================================

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id                        TEXT,
    customer_id                     TEXT,
    order_status                    TEXT,
    order_purchase_timestamp        TEXT,
    order_approved_at               TEXT,
    order_delivered_carrier_date    TEXT,
    order_delivered_customer_date   TEXT,
    order_estimated_delivery_date   TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_orders_order_id ON raw.orders (order_id);

CREATE TABLE IF NOT EXISTS raw.order_events (
    order_id                        TEXT,
    event_type                      TEXT,
    event_timestamp                 TEXT,
    derived_status                  TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_order_events_order_id ON raw.order_events (order_id);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id                        TEXT,
    order_item_id                   TEXT,
    product_id                      TEXT,
    seller_id                       TEXT,
    shipping_limit_date             TEXT,
    price                           TEXT,
    freight_value                   TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_order_items_order_id ON raw.order_items (order_id);
CREATE INDEX IF NOT EXISTS idx_raw_items_ord_item ON raw.order_items (order_id, order_item_id);

CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id                        TEXT,
    payment_sequential              TEXT,
    payment_type                    TEXT,
    payment_installments            TEXT,
    payment_value                   TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_order_payments_order_id ON raw.order_payments (order_id);

CREATE TABLE IF NOT EXISTS raw.order_reviews (
    review_id                       TEXT,
    order_id                        TEXT,
    review_score                    TEXT,
    review_comment_title            TEXT,
    review_comment_message          TEXT,
    review_creation_date            TEXT,
    review_answer_timestamp         TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_order_reviews_order_id ON raw.order_reviews (order_id);
CREATE INDEX IF NOT EXISTS idx_raw_reviews_rev_ord ON raw.order_reviews (review_id, order_id);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id                     TEXT,
    customer_unique_id              TEXT,
    customer_zip_code_prefix        TEXT,
    customer_city                   TEXT,
    customer_state                  TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
CREATE INDEX IF NOT EXISTS idx_raw_customers_customer_id ON raw.customers (customer_id);

CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id                       TEXT,
    seller_zip_code_prefix          TEXT,
    seller_city                     TEXT,
    seller_state                    TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id                      TEXT,
    product_category_name           TEXT,
    product_name_lenght             TEXT,
    product_description_lenght      TEXT,
    product_photos_qty              TEXT,
    product_weight_g                TEXT,
    product_length_cm               TEXT,
    product_height_cm               TEXT,
    product_width_cm                TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);

CREATE TABLE IF NOT EXISTS raw.geolocation (
    geolocation_zip_code_prefix     TEXT,
    geolocation_lat                 TEXT,
    geolocation_lng                 TEXT,
    geolocation_city                TEXT,
    geolocation_state               TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);

CREATE TABLE IF NOT EXISTS raw.category_translation (
    product_category_name           TEXT,
    product_category_name_english   TEXT,
    _batch_id                       TEXT NOT NULL,
    _source_file                    TEXT NOT NULL,
    _record_position                INTEGER NOT NULL,
    _loaded_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (_batch_id, _record_position)
);
