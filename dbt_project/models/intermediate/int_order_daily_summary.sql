-- models/intermediate/int_order_daily_summary.sql
-- Aggregates orders by date and region for business intelligence

{{ config(materialized='table', schema='intermediate') }}

SELECT
    DATE(ordered_at)                                                            AS order_date,
    region,
    COUNT(order_id)                                                             AS total_orders,
    COUNT(CASE WHEN order_status = 'confirmed' THEN 1 END)                     AS confirmed_orders,
    COUNT(CASE WHEN order_status = 'cancelled' THEN 1 END)                     AS cancelled_orders,
    COUNT(CASE WHEN order_status = 'returned'  THEN 1 END)                     AS returned_orders,
    SUM(gross_order_value)                                                      AS total_gross_revenue,
    SUM(net_order_value)                                                        AS total_net_revenue,
    ROUND(AVG(net_order_value), 2)                                              AS avg_order_value,
    ROUND(
        {{ safe_divide(
            'COUNT(CASE WHEN order_status = \'cancelled\' THEN 1 END)::NUMERIC',
            'COUNT(order_id)'
        ) }},
        4
    )                                                                           AS cancellation_rate,
    ROUND(
        {{ safe_divide(
            'COUNT(CASE WHEN order_status = \'returned\' THEN 1 END)::NUMERIC',
            'COUNT(order_id)'
        ) }},
        4
    )                                                                           AS return_rate
FROM {{ ref('stg_orders') }}
GROUP BY
    DATE(ordered_at),
    region
