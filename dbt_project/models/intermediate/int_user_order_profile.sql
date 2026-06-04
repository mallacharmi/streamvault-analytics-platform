-- models/intermediate/int_user_order_profile.sql
-- Aggregates per-user order history, identifies fraud flags, and most frequent region

{{ config(materialized='table', schema='intermediate') }}

WITH user_orders AS (
    SELECT
        user_id,
        MIN(DATE(ordered_at))                   AS first_order_date,
        MAX(DATE(ordered_at))                   AS last_order_date,
        COUNT(order_id)                         AS total_orders,
        SUM(net_order_value)                    AS total_net_revenue,
        ROUND(AVG(net_order_value), 2)          AS avg_order_value,
        COUNT(DISTINCT region)                  AS distinct_regions,
        (CURRENT_DATE - MAX(DATE(ordered_at)))  AS days_since_last_order
    FROM {{ ref('stg_orders') }}
    GROUP BY user_id
),

user_regions AS (
    -- Most frequent region per user using MODE()
    SELECT DISTINCT ON (user_id)
        user_id,
        region AS most_frequent_region
    FROM {{ ref('stg_orders') }}
    GROUP BY user_id, region
    ORDER BY user_id, COUNT(*) DESC
),

user_fraud AS (
    SELECT
        user_id,
        TRUE                    AS has_fraud_alert,
        MAX(fraud_score)        AS max_fraud_score
    FROM {{ ref('stg_fraud_alerts') }}
    GROUP BY user_id
)

SELECT
    uo.user_id,
    uo.first_order_date,
    uo.last_order_date,
    uo.total_orders,
    uo.total_net_revenue,
    uo.avg_order_value,
    uo.distinct_regions,
    ur.most_frequent_region,
    COALESCE(uf.has_fraud_alert, FALSE)     AS has_fraud_alert,
    uf.max_fraud_score,
    uo.days_since_last_order
FROM user_orders uo
LEFT JOIN user_regions ur
    ON uo.user_id = ur.user_id
LEFT JOIN user_fraud uf
    ON uo.user_id = uf.user_id
