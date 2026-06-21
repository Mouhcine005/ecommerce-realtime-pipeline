#!/bin/bash
# =============================================================================
# Connection Audit Script
# Verifies host/port connectivity for every service in the pipeline
# Run from project root after: docker compose up -d
# =============================================================================

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; ERRORS=$((ERRORS + 1)); }
warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }

ERRORS=0

echo "=============================================="
echo " E-Commerce Pipeline Connection Audit"
echo "=============================================="
echo ""

# --- Host-side connections (local apps) ---
echo "--- Local / Host Connections ---"

if python -c "import socket; s=socket.create_connection(('localhost',9092),5); s.close()" 2>/dev/null; then
    pass "Kafka localhost:9092 (event generator)"
else
    fail "Kafka localhost:9092 (event generator)"
fi

if python -c "import socket; s=socket.create_connection(('localhost',5432),5); s.close()" 2>/dev/null; then
    pass "PostgreSQL localhost:5432 (dashboard)"
else
    fail "PostgreSQL localhost:5432 (dashboard)"
fi

if python -c "import socket; s=socket.create_connection(('localhost',8080),5); s.close()" 2>/dev/null; then
    pass "Spark UI localhost:8080"
else
    fail "Spark UI localhost:8080"
fi

if python -c "import socket; s=socket.create_connection(('localhost',8081),5); s.close()" 2>/dev/null; then
    pass "Airflow UI localhost:8081 -> container:8080"
else
    fail "Airflow UI localhost:8081 -> container:8080"
fi

echo ""
echo "--- Docker Internal Connections ---"

# Kafka internal listener
if docker exec kafka kafka-broker-api-versions --bootstrap-server kafka:29092 >/dev/null 2>&1; then
    pass "Kafka kafka:29092 (Spark, kafka-init)"
else
    fail "Kafka kafka:29092 (Spark, kafka-init)"
fi

# PostgreSQL from dbt container
if docker exec dbt pg_isready -h postgres -p 5432 -U admin -d ecommerce >/dev/null 2>&1; then
    pass "PostgreSQL postgres:5432/ecommerce (dbt, Spark JDBC)"
else
    fail "PostgreSQL postgres:5432/ecommerce (dbt, Spark JDBC)"
fi

# Airflow metadata DB
if docker exec postgres psql -U admin -d airflow -c "SELECT 1" >/dev/null 2>&1; then
    pass "PostgreSQL postgres:5432/airflow (Airflow metadata)"
else
    fail "PostgreSQL postgres:5432/airflow (Airflow metadata)"
fi

# Spark master
if docker exec spark-worker bash -c "timeout 3 bash -c '</dev/tcp/spark-master/7077'" 2>/dev/null; then
    pass "Spark master spark-master:7077"
else
    fail "Spark master spark-master:7077"
fi

# Zookeeper
if docker exec zookeeper bash -c "echo ruok | nc localhost 2181 | grep -q imok" 2>/dev/null; then
    pass "Zookeeper zookeeper:2181"
else
    warn "Zookeeper health check tool unavailable (may still be running)"
fi

echo ""
echo "--- Expected Connection Matrix ---"
echo "  event_generator  -> localhost:9092        (KAFKA PLAINTEXT listener)"
echo "  spark-job        -> kafka:29092           (KAFKA PLAINTEXT_INTERNAL listener)"
echo "  spark-job        -> postgres:5432         (JDBC raw_events)"
echo "  spark-job        -> spark-master:7077    (Spark cluster)"
echo "  dbt              -> postgres:5432         (dbt profiles.yml)"
echo "  airflow          -> postgres:5432/airflow (metadata DB)"
echo "  airflow dbt tasks-> postgres:5432/ecommerce (dbt models)"
echo "  dashboard        -> localhost:5432       (published PostgreSQL port)"
echo ""

if [ "$ERRORS" -eq 0 ]; then
    echo -e "${GREEN}All connection checks passed.${NC}"
    exit 0
else
    echo -e "${RED}$ERRORS connection check(s) failed.${NC}"
    exit 1
fi
