# Phase 1: Discovery — Data Profile, Data Dictionary, and Assumptions

**Dataset:** Olist Brazilian E-Commerce Public Dataset (`olistbr/brazilian-ecommerce`, CC BY-NC-SA 4.0)  
**Source directory:** `data/raw/` (9 CSV files, excluded from Git)  
**Inspection date:** 2026-12-17  

---

## 1. Table Inventory & Key Verification

| File | Rows | Columns | Primary / Natural Key | Total vs Unique Key Count |
|---|---:|---:|---|---|
| `olist_orders_dataset.csv` | 99,441 | 8 | `order_id` | 99,441 / 99,441 (Unique) |
| `olist_order_items_dataset.csv` | 112,650 | 7 | `(order_id, order_item_id)` | 112,650 / 112,650 (Unique) |
| `olist_order_payments_dataset.csv` | 103,886 | 5 | `(order_id, payment_sequential)` | 103,886 / 103,886 (Unique) |
| `olist_order_reviews_dataset.csv` | 99,224 | 7 | `(review_id, order_id)` | 99,224 / 99,224 (Unique; `review_id` alone = 98,410 unique) |
| `olist_customers_dataset.csv` | 99,441 | 5 | `customer_id` | 99,441 / 99,441 (`customer_unique_id` = 96,096 unique) |
| `olist_sellers_dataset.csv` | 3,095 | 4 | `seller_id` | 3,095 / 3,095 (Unique) |
| `olist_products_dataset.csv` | 32,951 | 9 | `product_id` | 32,951 / 32,951 (Unique) |
| `olist_geolocation_dataset.csv` | 1,000,163 | 5 | None (`zip_prefix` repeats) | 1,000,163 rows / 19,015 unique `geolocation_zip_code_prefix` |
| `product_category_name_translation.csv` | 71 | 2 | `product_category_name` | 71 / 71 (Unique) |

---

## 2. Referential Integrity & Trap Verification

### Foreign Key Checks (Observed)
- `orders.customer_id` ↔ `customers.customer_id`: **0** mismatches (exact 1:1 relationship).
- `order_items.order_id` → `orders.order_id`: **0** orphans (`775` orders have no items: 603 `unavailable`, 164 `canceled`, 5 `created`, 2 `invoiced`, 1 `shipped`).
- `order_items.product_id` → `products.product_id`: **0** orphans.
- `order_items.seller_id` → `sellers.seller_id`: **0** orphans.
- `payments.order_id` → `orders.order_id`: **0** orphans (`1` order has no payment rows).
- `reviews.order_id` → `orders.order_id`: **0** orphans (`768` orders have no reviews).
- `products.product_category_name` → `product_category_name_translation`: **2 categories missing translations**: `pc_gamer` and `portateis_cozinha_e_preparadores_de_alimentos` (plus `610` products with null category).
- Geolocation zip prefix coverage: `157` customer zip prefixes and `7` seller zip prefixes are absent from `olist_geolocation_dataset.csv`.

### Known Traps Verified Against Real Data
1. **`customer_id` vs `customer_unique_id`:** Confirmed. `99,441` unique `customer_id`s map 1:1 to orders; `96,096` unique `customer_unique_id`s represent repeat buyers.
2. **Multi-item & multi-seller orders:** `9,803` orders have >1 item; **`1,278` orders have >1 seller** (`1,275` of those are delivered with both dates). In all single-seller multi-item orders, `shipping_limit_date` is identical across items (`0` discrepancies).
3. **Repeated `review_id` & multi-review orders:** `789` `review_id`s repeat across orders (`814` extra rows; all sharing the same score across orders). `(review_id, order_id)` is 100% unique. `547` orders have >1 review (`98,673` unique `order_id`s in reviews).
4. **Geolocation multiplicity:** `1,000,163` rows map to `19,015` unique 5-digit zip prefixes; must be aggregated to one centroid per zip prefix before any join.
5. **Misspelled source columns in `olist_products_dataset.csv`:** Confirmed exact headers `product_name_lenght` and `product_description_lenght` (raw layer keeps exact source names; staging renames to `product_name_length` and `product_description_length`).

---

## 3. Time Span, Order Statuses, and Data Quality Anomalies

### Time Span
- `order_purchase_timestamp`: `2016-09-04 21:15:19` to `2018-10-17 17:30:18` (25 distinct purchase months; `2016-11` has 0 orders; `2016-12` has 1; `2018-09` has 16; `2018-10` has 4).
- `order_delivered_customer_date`: `2016-10-11 13:46:32` to `2018-10-17 13:22:46`.
- `review_creation_date`: `2016-10` to `2018-08`.

### Order Status vs Timestamp Presence
| Status | Count | Has Approved | Has Carrier | Has Delivered | Has Estimated |
|---|---:|---:|---:|---:|---:|
| `delivered` | 96,478 | 96,464 | 96,476 | 96,470 | 96,478 |
| `shipped` | 1,107 | 1,107 | 1,107 | 0 | 1,107 |
| `canceled` | 625 | 484 | 75 | 6 | 625 |
| `unavailable` | 609 | 609 | 0 | 0 | 609 |
| `invoiced` | 314 | 314 | 0 | 0 | 314 |
| `processing` | 301 | 301 | 0 | 0 | 301 |
| `created` | 5 | 0 | 0 | 0 | 5 |
| `approved` | 2 | 2 | 0 | 0 | 2 |

### Baseline Delivery Metrics (Raw Full Dataset)
- Delivered orders with both `order_delivered_customer_date` and `order_estimated_delivery_date`: **96,470** (8 `delivered` orders lack delivery timestamp).
- Late orders (`delivered_date::date > estimated_date::date`): **6,534** (**6.7731%** baseline late rate).
- Single-seller delivered (both dates): **95,195**.
- Multi-seller delivered (both dates): **1,275** (excluded from route attribution per spec, reported explicitly).

### Anomalies Observed
- **Timestamp ordering anomalies:**
  - `order_delivered_carrier_date < order_approved_at`: **1,359** orders (approval batch timestamp recorded after carrier handover; flag as warning, do not discard).
  - `order_delivered_carrier_date < order_purchase_timestamp`: **166** orders (impossible physical timeline → quarantine).
  - `order_delivered_customer_date < order_delivered_carrier_date`: **23** orders (impossible delivery before handover → quarantine).
  - `delivered` status missing `order_delivered_customer_date`: **8** orders (flag/exclude from delivery rate denominator).
  - `canceled` status with `order_delivered_customer_date`: **6** orders.
  - `review_creation_date < order_purchase_timestamp::date`: **64** reviews (flag/quarantine).
- **Numeric checks:**
  - `price <= 0` or `freight_value < 0`: **0** rows.
  - `review_score` outside `1..5`: **0** rows.
  - `payment_value <= 0`: **9** rows (all `0.00`: 6 `voucher`, 3 `not_defined`).
  - `product_weight_g == 0`: **4** products.

---

## 4. Data Dictionary (Source Columns & Types)

1. **`orders`**: `order_id` (text PK), `customer_id` (text FK), `order_status` (text), `order_purchase_timestamp` (timestamp), `order_approved_at` (timestamp nullable), `order_delivered_carrier_date` (timestamp nullable), `order_delivered_customer_date` (timestamp nullable), `order_estimated_delivery_date` (timestamp).
2. **`order_items`**: `order_id` (text PK/FK), `order_item_id` (int PK), `product_id` (text FK), `seller_id` (text FK), `shipping_limit_date` (timestamp), `price` (numeric(10,2)), `freight_value` (numeric(10,2)).
3. **`order_payments`**: `order_id` (text PK/FK), `payment_sequential` (int PK), `payment_type` (text), `payment_installments` (int), `payment_value` (numeric(10,2)).
4. **`order_reviews`**: `review_id` (text PK1), `order_id` (text PK2/FK), `review_score` (int 1..5), `review_comment_title` (text nullable), `review_comment_message` (text nullable), `review_creation_date` (timestamp), `review_answer_timestamp` (timestamp).
5. **`customers`**: `customer_id` (text PK), `customer_unique_id` (text), `customer_zip_code_prefix` (text 5-char), `customer_city` (text), `customer_state` (text 2-char).
6. **`sellers`**: `seller_id` (text PK), `seller_zip_code_prefix` (text 5-char), `seller_city` (text), `seller_state` (text 2-char).
7. **`products`**: `product_id` (text PK), `product_category_name` (text nullable), `product_name_lenght` (int nullable), `product_description_lenght` (int nullable), `product_photos_qty` (int nullable), `product_weight_g` (numeric nullable), `product_length_cm` (numeric nullable), `product_height_cm` (numeric nullable), `product_width_cm` (numeric nullable).
8. **`geolocation`**: `geolocation_zip_code_prefix` (text 5-char), `geolocation_lat` (numeric), `geolocation_lng` (numeric), `geolocation_city` (text), `geolocation_state` (text 2-char).
9. **`category_translation`**: `product_category_name` (text PK), `product_category_name_english` (text).

---

## 5. Key Assumptions & Decisions Entering Phase 2
1. **Cancellation replay assumption:** `canceled` and `unavailable` orders have no dedicated cancellation timestamp in Olist. During monthly replay, an order with status `canceled` or `unavailable` is revealed with that terminal status in the month of its **latest known timestamp** (`GREATEST(purchase, approved, carrier, delivered)`), documented explicitly as a simulation assumption and never treated as an observed cancellation timestamp.
2. **Timestamp anomaly split:** `carrier < approved` (1,359 real rows) is treated as a **non-blocking warning** (likely batch-recorded approval), whereas `carrier < purchase` (166 rows) and `delivered < carrier` (23 rows) are **quarantined** with explicit reason codes so metrics remain physically valid and reconcilable.
3. **Missing category translations:** `pc_gamer` and `portateis_cozinha_e_preparadores_de_alimentos` are preserved using fallback English/Portuguese labeling (`COALESCE(english, portuguese, 'uncategorized')`) and flagged as warnings.
