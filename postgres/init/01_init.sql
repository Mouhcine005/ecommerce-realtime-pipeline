-- =============================================================================
-- PostgreSQL initialization script
-- Creates raw_events table for Spark stream processor JDBC writes
-- =============================================================================

CREATE TABLE IF NOT EXISTS raw_events (
    user_id         VARCHAR(64),
    event_type      VARCHAR(32),
    product_id      VARCHAR(64),
    product_name    VARCHAR(255),
    category        VARCHAR(64),
    price           DOUBLE PRECISION,
    quantity        INTEGER,
    event_timestamp TIMESTAMP,
    event_date      DATE
);

CREATE INDEX IF NOT EXISTS idx_raw_events_event_type ON raw_events (event_type);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_date ON raw_events (event_date);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_timestamp ON raw_events (event_timestamp);

-- Grant permissions to admin user
GRANT ALL PRIVILEGES ON TABLE raw_events TO admin;
