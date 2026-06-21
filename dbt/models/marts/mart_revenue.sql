-- =============================================================================
-- mart_revenue.sql - Revenue analytics mart
-- Aggregates purchase events by hour, date, and category
-- Includes rolling 1-hour revenue window
-- =============================================================================

{{ config(materialized='table') }}

WITH purchases AS (
    SELECT
        user_id,
        product_id,
        product_name,
        category,
        price,
        quantity,
        event_timestamp,
        event_date,
        price * quantity AS line_revenue
    FROM {{ ref('stg_events') }}
    WHERE event_type = 'purchase'
      AND quantity > 0
),

hourly_agg AS (
    SELECT
        DATE_TRUNC('hour', event_timestamp) AS event_hour,
        event_date,
        category,
        SUM(line_revenue) AS total_revenue,
        COUNT(*) AS order_count,
        AVG(line_revenue) AS avg_order_value
    FROM purchases
    GROUP BY
        DATE_TRUNC('hour', event_timestamp),
        event_date,
        category
)

SELECT
    event_hour,
    event_date,
    category,
    total_revenue,
    order_count,
    avg_order_value,

    -- Rolling 1-hour revenue window per category
    SUM(total_revenue) OVER (
        PARTITION BY category
        ORDER BY event_hour
        ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
    ) AS rolling_1hr_revenue

FROM hourly_agg
ORDER BY event_hour DESC, category
