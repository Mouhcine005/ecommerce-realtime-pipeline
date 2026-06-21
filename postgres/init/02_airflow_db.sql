-- =============================================================================
-- Airflow metadata database (separate from ecommerce analytics database)
-- Airflow connects to postgres:5432/airflow inside Docker network
-- =============================================================================

CREATE DATABASE airflow;

GRANT ALL PRIVILEGES ON DATABASE airflow TO admin;
