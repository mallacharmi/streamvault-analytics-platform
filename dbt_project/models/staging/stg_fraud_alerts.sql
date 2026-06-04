-- models/staging/stg_fraud_alerts.sql
-- Cleans raw.fraud_alerts: adds is_high_confidence flag

{{ config(materialized='view', schema='staging') }}

SELECT
    alert_id,
    order_id,
    user_id,
    fraud_rule,
    CAST(fraud_score AS NUMERIC(5, 4))  AS fraud_score,
    detected_at,
    details,
    CASE
        WHEN fraud_score >= 0.7 THEN TRUE
        ELSE FALSE
    END                                 AS is_high_confidence,
    {{ dbt.current_timestamp() }}       AS _loaded_at
FROM raw.fraud_alerts
