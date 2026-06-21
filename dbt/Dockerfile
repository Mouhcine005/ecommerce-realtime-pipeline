# =============================================================================
# dbt Docker Image
# Runs dbt transformations against PostgreSQL on a 5-minute loop
# =============================================================================
FROM python:3.11-slim

WORKDIR /dbt

# Install dbt with PostgreSQL adapter and pg client for health checks
RUN apt-get update -qq \
    && apt-get install -y -qq postgresql-client \
    && pip install --no-cache-dir dbt-postgres==1.7.4 "protobuf>=4.23,<5" \
    && rm -rf /var/lib/apt/lists/*

# Copy dbt project files
COPY dbt_project.yml profiles.yml ./
COPY models ./models

# Entrypoint script: run dbt on startup then loop every 5 minutes
COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
