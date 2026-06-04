-- models/staging/stg_user_events.sql
-- Cleans raw.user_events: renames timestamp, filters nulls, adds metadata

{{ config(materialized='view', schema='staging') }}

SELECT
    event_id,
    user_id,
    event_type,
    product_id,
    session_id,
    page_url,
    device_type,
    ip_address,
    event_timestamp                AS occurred_at,
    properties,
    ingested_at,
    {{ dbt.current_timestamp() }}  AS _loaded_at
FROM raw.user_events
WHERE
    session_id IS NOT NULL
    AND session_id != ''
