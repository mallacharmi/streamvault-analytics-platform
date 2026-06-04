-- models/staging/stg_inventory.sql
-- Cleans raw.inventory_updates: adds is_inbound flag, metadata

{{ config(materialized='view', schema='staging') }}

SELECT
    update_id,
    product_id,
    warehouse_id,
    quantity_delta,
    update_type,
    updated_at,
    ingested_at,
    CASE
        WHEN update_type IN ('restock', 'return') THEN TRUE
        ELSE FALSE
    END                            AS is_inbound,
    {{ dbt.current_timestamp() }}  AS _loaded_at
FROM raw.inventory_updates
