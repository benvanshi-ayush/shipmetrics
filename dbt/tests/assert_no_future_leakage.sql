-- Ensures no order in fact_orders has timestamps beyond its loaded batch_end.
SELECT f.order_id, f.last_batch_id, f.order_purchase_timestamp, b.batch_end
FROM {{ ref('fact_orders') }} f
JOIN {{ source('audit', 'audit_batches') }} b
  ON b.batch_id = f.last_batch_id
WHERE f.order_purchase_timestamp > (b.batch_end AT TIME ZONE 'UTC')
   OR (f.order_approved_at IS NOT NULL AND f.order_approved_at > (b.batch_end AT TIME ZONE 'UTC'))
   OR (f.order_delivered_carrier_date IS NOT NULL AND f.order_delivered_carrier_date > (b.batch_end AT TIME ZONE 'UTC'))
   OR (f.order_delivered_customer_date IS NOT NULL AND f.order_delivered_customer_date > (b.batch_end AT TIME ZONE 'UTC'))
