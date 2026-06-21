# =============================================================================
# Airflow Docker Image
# Orchestrates dbt pipeline with LocalExecutor
# =============================================================================
FROM apache/airflow:2.7.0-python3.11

USER root

# Install system dependencies for PostgreSQL client
RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install dbt with PostgreSQL adapter and psycopg2 for connections
RUN pip install --no-cache-dir \
    dbt-postgres==1.7.4 \
    psycopg2-binary==2.9.9 \
    "protobuf>=4.23,<5"

# Set dbt project path
ENV DBT_PROJECT_DIR=/dbt
ENV DBT_PROFILES_DIR=/dbt
