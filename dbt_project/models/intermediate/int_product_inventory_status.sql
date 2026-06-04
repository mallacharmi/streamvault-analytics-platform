-- models/intermediate/int_product_inventory_status.sql
-- Computes current available stock per product per warehouse

{{ config(materialized='table', schema='intermediate') }}

SELECT
    product_id,
    warehouse_id,
    SUM(CASE WHEN is_inbound = TRUE  THEN quantity_delta ELSE 0 END)        AS total_inbound,
    SUM(CASE WHEN is_inbound = FALSE THEN ABS(quantity_delta) ELSE 0 END)   AS total_outbound,
    SUM(CASE WHEN is_inbound = TRUE  THEN quantity_delta ELSE 0 END)
        - SUM(CASE WHEN is_inbound = FALSE THEN ABS(quantity_delta) ELSE 0 END)
                                                                             AS current_stock,
    MAX(updated_at)                                                          AS last_update_at,
    CASE
        WHEN (
            SUM(CASE WHEN is_inbound = TRUE  THEN quantity_delta ELSE 0 END)
            - SUM(CASE WHEN is_inbound = FALSE THEN ABS(quantity_delta) ELSE 0 END)
        ) < 10 THEN TRUE
        ELSE FALSE
    END                                                                      AS restock_needed
FROM {{ ref('stg_inventory') }}
GROUP BY
    product_id,
    warehouse_id
