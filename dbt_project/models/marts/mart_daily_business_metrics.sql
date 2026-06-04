-- models/marts/mart_daily_business_metrics.sql
-- Joins daily order summaries with fraud signal counts

{{ config(materialized='table', schema='marts') }}

WITH daily_orders AS (
    SELECT * FROM {{ ref('int_order_daily_summary') }}
),

daily_fraud AS (
    SELECT
        DATE(detected_at)               AS fraud_date,
        -- We need region from orders; fraud alerts don't have region directly
        -- We'll join on user_id → orders to get region
        COUNT(*)                        AS fraud_alerts_count,
        COUNT(CASE WHEN is_high_confidence THEN 1 END) AS high_confidence_alerts
    FROM {{ ref('stg_fraud_alerts') }}
    GROUP BY DATE(detected_at)
),

-- Fraud counts per date and region by joining back through orders
fraud_by_region AS (
    SELECT
        DATE(fa.detected_at)            AS fraud_date,
        o.region                        AS region,
        COUNT(fa.alert_id)              AS fraud_alerts_count,
        COUNT(CASE WHEN fa.is_high_confidence THEN 1 END) AS high_confidence_alerts
    FROM {{ ref('stg_fraud_alerts') }} fa
    LEFT JOIN {{ ref('stg_orders') }} o
        ON fa.order_id = o.order_id
    WHERE o.region IS NOT NULL
    GROUP BY DATE(fa.detected_at), o.region
)

SELECT
    ord.order_date                               AS metric_date,
    ord.region,
    ord.total_orders,
    ord.confirmed_orders,
    ord.cancelled_orders,
    ord.returned_orders,
    ord.total_gross_revenue,
    ord.total_net_revenue,
    ord.avg_order_value,
    ord.cancellation_rate,
    ord.return_rate,
    COALESCE(fbr.fraud_alerts_count, 0)         AS fraud_alerts_count,
    COALESCE(fbr.high_confidence_alerts, 0)     AS high_confidence_alerts,
    ROUND(
        COALESCE(fbr.fraud_alerts_count, 0)::NUMERIC
        / NULLIF(ord.total_orders, 0),
        4
    )                                           AS fraud_alert_rate
FROM daily_orders ord
LEFT JOIN fraud_by_region fbr
    ON ord.order_date = fbr.fraud_date
    AND ord.region = fbr.region
