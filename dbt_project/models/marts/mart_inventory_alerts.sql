-- models/marts/mart_inventory_alerts.sql
-- Returns products where restock is needed with severity classification

{{ config(materialized='table', schema='marts') }}

SELECT
    product_id,
    warehouse_id,
    current_stock,
    last_update_at,
    DATE_PART('day', CURRENT_TIMESTAMP - last_update_at)::INTEGER   AS days_since_update,
    CASE
        WHEN current_stock = 0          THEN 'CRITICAL'
        WHEN current_stock BETWEEN 1 AND 9 THEN 'WARNING'
        ELSE 'OK'
    END                                                              AS alert_severity
FROM {{ ref('int_product_inventory_status') }}
WHERE restock_needed = TRUE
