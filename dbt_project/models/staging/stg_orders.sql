-- models/staging/stg_orders.sql
-- Cleans raw.orders: casts types, renames columns, filters bad data, adds metadata

{{ config(materialized='view', schema='staging') }}

SELECT
    order_id,
    user_id,
    product_id,
    CAST(quantity AS INTEGER)                                           AS quantity,
    CAST(unit_price AS NUMERIC(10, 2))                                  AS unit_price,
    COALESCE(CAST(discount_pct AS NUMERIC(5, 2)), 0.00)                 AS discount_pct,
    -- Computed columns
    CAST(quantity * unit_price AS NUMERIC(14, 2))                       AS gross_order_value,
    CAST(quantity * unit_price * (1 - COALESCE(discount_pct, 0) / 100.0) AS NUMERIC(14, 4))
                                                                        AS net_order_value,
    order_status,
    region,
    created_at                                                          AS ordered_at,
    ingested_at,
    {{ dbt.current_timestamp() }}                                       AS _loaded_at
FROM raw.orders
WHERE
    quantity > 0
    AND unit_price > 0
    AND order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned')
