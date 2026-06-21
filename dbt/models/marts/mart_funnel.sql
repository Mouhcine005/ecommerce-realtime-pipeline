-- =============================================================================
-- mart_funnel.sql - Conversion funnel analytics mart
-- Calculates cart_rate, purchase_rate, and overall_conversion by category
-- =============================================================================

{{ config(materialized='table') }}

WITH event_counts AS (
    SELECT
        user_id,
        category,
        -- Session approximated by user + date (events within same day)
        CONCAT(user_id, '_', event_date::TEXT) AS session_id,
        SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
        SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_carts,
        SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
    FROM {{ ref('stg_events') }}
    GROUP BY
        user_id,
        category,
        CONCAT(user_id, '_', event_date::TEXT)
),

category_agg AS (
    SELECT
        category,
        SUM(page_views) AS total_page_views,
        SUM(add_to_carts) AS total_add_to_carts,
        SUM(purchases) AS total_purchases,
        COUNT(DISTINCT session_id) AS total_sessions,
        COUNT(DISTINCT user_id) AS total_users
    FROM event_counts
    GROUP BY category
)

SELECT
    category,
    total_page_views,
    total_add_to_carts,
    total_purchases,
    total_sessions,
    total_users,

    -- cart_rate = add_to_cart / page_view
    CASE
        WHEN total_page_views > 0
        THEN ROUND((total_add_to_carts::NUMERIC / total_page_views) * 100, 2)
        ELSE 0
    END AS cart_rate_pct,

    -- purchase_rate = purchase / add_to_cart
    CASE
        WHEN total_add_to_carts > 0
        THEN ROUND((total_purchases::NUMERIC / total_add_to_carts) * 100, 2)
        ELSE 0
    END AS purchase_rate_pct,

    -- overall_conversion = purchase / page_view
    CASE
        WHEN total_page_views > 0
        THEN ROUND((total_purchases::NUMERIC / total_page_views) * 100, 2)
        ELSE 0
    END AS overall_conversion_pct

FROM category_agg
ORDER BY category
