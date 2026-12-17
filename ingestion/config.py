"""Configuration and table data contracts for ShipMetrics ingestion."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env", override=False)


@dataclass(frozen=True)
class TableContract:
    table_name: str
    source_filename: str
    columns: tuple[str, ...]
    is_reference: bool = False


TABLE_CONTRACTS: dict[str, TableContract] = {
    "orders": TableContract(
        table_name="orders",
        source_filename="olist_orders_dataset.csv",
        columns=(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ),
    ),
    "order_events": TableContract(
        table_name="order_events",
        source_filename="order_events.csv",
        columns=("order_id", "event_type", "event_timestamp", "derived_status"),
    ),
    "order_items": TableContract(
        table_name="order_items",
        source_filename="olist_order_items_dataset.csv",
        columns=(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ),
    ),
    "order_payments": TableContract(
        table_name="order_payments",
        source_filename="olist_order_payments_dataset.csv",
        columns=(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ),
    ),
    "order_reviews": TableContract(
        table_name="order_reviews",
        source_filename="olist_order_reviews_dataset.csv",
        columns=(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ),
    ),
    "customers": TableContract(
        table_name="customers",
        source_filename="olist_customers_dataset.csv",
        columns=(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ),
    ),
    "sellers": TableContract(
        table_name="sellers",
        source_filename="olist_sellers_dataset.csv",
        columns=(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ),
        is_reference=True,
    ),
    "products": TableContract(
        table_name="products",
        source_filename="olist_products_dataset.csv",
        columns=(
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ),
        is_reference=True,
    ),
    "geolocation": TableContract(
        table_name="geolocation",
        source_filename="olist_geolocation_dataset.csv",
        columns=(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ),
        is_reference=True,
    ),
    "category_translation": TableContract(
        table_name="category_translation",
        source_filename="product_category_name_translation.csv",
        columns=("product_category_name", "product_category_name_english"),
        is_reference=True,
    ),
}


def get_pg_dsn() -> str:
    """Build PostgreSQL connection DSN from environment variables."""
    host = os.getenv("SHIPMETRICS_PG_HOST") or os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("SHIPMETRICS_PG_PORT") or os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("SHIPMETRICS_PG_DB") or os.getenv("POSTGRES_DB", "shipmetrics")
    user = os.getenv("SHIPMETRICS_PG_USER") or os.getenv("POSTGRES_USER", "shipmetrics_admin")
    password = os.getenv("SHIPMETRICS_PG_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


def get_data_dir() -> Path:
    """Return configured data directory path."""
    return Path(os.getenv("SHIPMETRICS_DATA_DIR", str(PROJECT_ROOT / "data")))
