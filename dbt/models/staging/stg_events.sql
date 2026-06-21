-- =============================================================================
-- stg_events.sql - Staging model for raw e-commerce events
-- Source: raw_events table populated by Spark stream processor
-- Cleans nulls, casts types, adds ingestion_timestamp
-- =============================================================================

{{ config(materialized='view') }}

WITH source AS (
    SELECT
        user_id,
        event_type,
        product_id,
        product_name,
        category,
        price,
        quantity,
        event_timestamp,
        event_date
    FROM {{ source('raw', 'events') }}
),

cleaned AS (
    SELECT
        -- Clean and cast user identifier
        COALESCE(TRIM(user_id), 'unknown') AS user_id,

        -- Normalize event type to lowercase
        LOWER(TRIM(COALESCE(event_type, 'unknown'))) AS event_type,

        -- Product fields with null handling
        COALESCE(TRIM(product_id), 'unknown') AS product_id,
        COALESCE(TRIM(product_name), 'Unknown Product') AS product_name,
        COALESCE(TRIM(category), 'Unknown') AS category,

        -- Numeric fields with defaults
        COALESCE(price, 0.0)::DOUBLE PRECISION AS price,
        COALESCE(quantity, 0)::INTEGER AS quantity,

        -- Timestamp fields
        COALESCE(event_timestamp, CURRENT_TIMESTAMP) AS event_timestamp,
        COALESCE(event_date, CURRENT_DATE) AS event_date,

        -- Ingestion metadata
        CURRENT_TIMESTAMP AS ingestion_timestamp

    FROM source
    WHERE user_id IS NOT NULL
      AND event_type IS NOT NULL
)

SELECT * FROM cleaned
