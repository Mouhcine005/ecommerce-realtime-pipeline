#!/bin/bash
# =============================================================================
# dbt Entrypoint - Run staging and marts, then loop every 5 minutes
# =============================================================================

set -e

echo "[dbt] Waiting for PostgreSQL to be ready..."
until pg_isready -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" 2>/dev/null; do
    echo "[dbt] PostgreSQL not ready, waiting 5s..."
    sleep 5
done

echo "[dbt] PostgreSQL is ready."

run_dbt() {
    echo "[dbt] Running at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    dbt deps --profiles-dir /dbt 2>/dev/null || true
    dbt run --profiles-dir /dbt --select staging || return 1
    dbt run --profiles-dir /dbt --select marts || return 1
    dbt test --profiles-dir /dbt || return 1
    echo "[dbt] Run complete."
}

# Initial run on startup (do not exit container if first run fails before data exists)
run_dbt || echo "[dbt] Initial run skipped or failed — will retry in 5 minutes."

# Loop every 5 minutes (300 seconds)
while true; do
    echo "[dbt] Sleeping 5 minutes until next run..."
    sleep 300
    run_dbt
done
