"""
Airflow DAG: E-Commerce dbt Pipeline
=====================================
Orchestrates dbt staging, marts, and test runs every 5 minutes.
Tasks: check_postgres -> run_dbt_staging -> run_dbt_marts -> run_dbt_tests
"""

import logging
import os
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# =============================================================================
# Configuration - PostgreSQL connection from environment
# =============================================================================
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "ecommerce")
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/dbt")

# Full path to dbt executable inside the Airflow container
DBT_BIN = "/home/airflow/.local/bin/dbt"

logger = logging.getLogger(__name__)


def check_postgres_connection(**context) -> None:
    """
    Verify PostgreSQL is reachable before running dbt tasks.
    Retries are handled by Airflow task retry policy.
    """
    try:
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            connect_timeout=10,
        )
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        result = cursor.fetchone()
        cursor.close()
        conn.close()

        if result[0] == 1:
            logger.info("PostgreSQL connection successful.")
        else:
            raise ConnectionError("Unexpected response from PostgreSQL health check.")
    except Exception as exc:
        logger.error(f"PostgreSQL connection failed: {exc}")
        raise


def on_failure_callback(context) -> None:
    """
    Log failure message when any task in the DAG fails.
    No email notification required per project spec.
    """
    task_instance = context.get("task_instance")
    logger.error(
        f"DAG task failed: {task_instance.task_id} | "
        f"Execution date: {context.get('execution_date')} | "
        f"Log URL: {task_instance.log_url}"
    )


# =============================================================================
# DAG Definition
# =============================================================================
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="ecommerce_dbt_pipeline",
    default_args=default_args,
    description="Run dbt staging, marts, and tests for e-commerce analytics",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ecommerce", "dbt", "analytics"],
) as dag:

    # Task 1: Verify PostgreSQL is available
    check_postgres = PythonOperator(
        task_id="check_postgres_connection",
        python_callable=check_postgres_connection,
    )

    # Task 2: Run dbt staging models
    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} run --profiles-dir {DBT_PROJECT_DIR} --select staging"
        ),
        env={
            "POSTGRES_HOST": POSTGRES_HOST,
            "POSTGRES_PORT": POSTGRES_PORT,
            "POSTGRES_DB": POSTGRES_DB,
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        },
    )

    # Task 3: Run dbt mart models
    run_dbt_marts = BashOperator(
        task_id="run_dbt_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} run --profiles-dir {DBT_PROJECT_DIR} --select marts"
        ),
        env={
            "POSTGRES_HOST": POSTGRES_HOST,
            "POSTGRES_PORT": POSTGRES_PORT,
            "POSTGRES_DB": POSTGRES_DB,
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        },
    )

    # Task 4: Run dbt data quality tests
    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} test --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env={
            "POSTGRES_HOST": POSTGRES_HOST,
            "POSTGRES_PORT": POSTGRES_PORT,
            "POSTGRES_DB": POSTGRES_DB,
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        },
    )

    # Task execution order
    check_postgres >> run_dbt_staging >> run_dbt_marts >> run_dbt_tests