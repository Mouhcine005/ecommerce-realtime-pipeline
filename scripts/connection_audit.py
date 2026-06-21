# =============================================================================
# Connection Audit Script (Windows / cross-platform)
# Verifies host/port connectivity for every service in the pipeline
# Run from project root after: docker compose up -d
# =============================================================================

import socket
import subprocess
import sys


def check_tcp(host: str, port: int, label: str) -> bool:
    """Try opening a TCP connection; return True on success."""
    try:
        with socket.create_connection((host, port), timeout=5):
            print(f"[PASS] {label} ({host}:{port})")
            return True
    except OSError as exc:
        print(f"[FAIL] {label} ({host}:{port}) - {exc}")
        return False


def run_docker_exec(container: str, command: list[str], label: str) -> bool:
    """Run a command inside a Docker container."""
    try:
        result = subprocess.run(
            ["docker", "exec", container, *command],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if result.returncode == 0:
            print(f"[PASS] {label}")
            return True
        print(f"[FAIL] {label} - {result.stderr.strip() or result.stdout.strip()}")
        return False
    except (subprocess.SubprocessError, FileNotFoundError) as exc:
        print(f"[FAIL] {label} - {exc}")
        return False


def main() -> int:
    print("=" * 50)
    print(" E-Commerce Pipeline Connection Audit")
    print("=" * 50)
    print()

    errors = 0

    print("--- Local / Host Connections ---")
    host_checks = [
        ("localhost", 9092, "Kafka (event generator)"),
        ("localhost", 5432, "PostgreSQL (dashboard)"),
        ("localhost", 8080, "Spark UI"),
        ("localhost", 8081, "Airflow UI (host -> container:8080)"),
    ]
    for host, port, label in host_checks:
        if not check_tcp(host, port, label):
            errors += 1

    print()
    print("--- Docker Internal Connections ---")
    internal_checks = [
        (
            "kafka",
            ["kafka-broker-api-versions", "--bootstrap-server", "kafka:29092"],
            "Kafka kafka:29092 (Spark, kafka-init)",
        ),
        (
            "kafka",
            ["bash", "-c", "timeout 3 bash -c '</dev/tcp/postgres/5432'"],
            "PostgreSQL postgres:5432/ecommerce (dbt, Spark JDBC)",
        ),
        (
            "postgres",
            ["psql", "-U", "admin", "-d", "airflow", "-c", "SELECT 1"],
            "PostgreSQL postgres:5432/airflow (Airflow metadata)",
        ),
    ]
    for container, command, label in internal_checks:
        if not run_docker_exec(container, command, label):
            errors += 1

    # Spark master port check via spark-worker container
    if not run_docker_exec(
        "spark-worker",
        ["bash", "-c", "timeout 3 bash -c '</dev/tcp/spark-master/7077'"],
        "Spark master spark-master:7077",
    ):
        errors += 1

    print()
    print("--- Expected Connection Matrix ---")
    print("  event_generator  -> localhost:9092         (KAFKA PLAINTEXT listener)")
    print("  spark-job        -> kafka:29092            (KAFKA PLAINTEXT_INTERNAL listener)")
    print("  spark-job        -> postgres:5432          (JDBC raw_events)")
    print("  spark-job        -> spark-master:7077     (Spark cluster)")
    print("  dbt              -> postgres:5432          (dbt profiles.yml)")
    print("  airflow          -> postgres:5432/airflow  (metadata DB)")
    print("  airflow dbt tasks-> postgres:5432/ecommerce (dbt models)")
    print("  dashboard        -> localhost:5432        (published PostgreSQL port)")
    print()

    if errors == 0:
        print("All connection checks passed.")
        return 0

    print(f"{errors} connection check(s) failed.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
