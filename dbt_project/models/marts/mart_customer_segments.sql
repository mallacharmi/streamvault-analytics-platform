-- models/marts/mart_customer_segments.sql
-- Classifies each user into a business segment and risk label

{{ config(materialized='table', schema='marts') }}

SELECT
    user_id,
    first_order_date,
    last_order_date,
    total_orders,
    total_net_revenue,
    avg_order_value,
    days_since_last_order,
    has_fraud_alert,
    -- Customer segment (priority order)
    CASE
        WHEN total_net_revenue >= 10000 AND days_since_last_order <= 30  THEN 'VIP_ACTIVE'
        WHEN total_net_revenue >= 10000 AND days_since_last_order > 30   THEN 'VIP_LAPSED'
        WHEN total_orders >= 5          AND days_since_last_order <= 60  THEN 'LOYAL_ACTIVE'
        WHEN total_orders >= 5          AND days_since_last_order > 60   THEN 'LOYAL_CHURNED'
        WHEN total_orders BETWEEN 2 AND 4                                THEN 'REPEAT_BUYER'
        WHEN total_orders = 1           AND days_since_last_order <= 30  THEN 'NEW_CUSTOMER'
        WHEN total_orders = 1           AND days_since_last_order > 30   THEN 'ONE_TIME_LAPSED'
        ELSE 'UNCLASSIFIED'
    END                             AS customer_segment,
    -- Risk label
    CASE
        WHEN has_fraud_alert = TRUE AND max_fraud_score >= 0.7 THEN 'HIGH_RISK'
        WHEN has_fraud_alert = TRUE AND max_fraud_score < 0.7  THEN 'MEDIUM_RISK'
        ELSE 'CLEAN'
    END                             AS risk_label
FROM {{ ref('int_user_order_profile') }}
