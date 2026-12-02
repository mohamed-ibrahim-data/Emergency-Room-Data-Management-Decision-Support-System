"""
ER Medallion Pipeline DAG
=========================
Production-grade Airflow 3.x DAG that orchestrates the Emergency Room
Medallion ETL pipeline on Apache Spark:

    [bronze_extract] ──▶ [silver_transform] ──▶ [gold_load]

All customizable settings include commented-out alternatives right below them
so you can adjust schedules, retries, resources, or optional tasks easily.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Optional: uncomment if you want Start/End markers or Python pre/post checks
# from airflow.providers.standard.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)


# =============================================================================
# 1. SCHEDULE & PIPELINE CONFIGURATION (Edit / Uncomment as needed)
# =============================================================================

# Choose ONE schedule by uncommenting it and commenting out the others:
SCHEDULE = "0 2 * * *"              # Every day at 02:00 AM 
# SCHEDULE = "@hourly"              # Every hour at minute 0
# SCHEDULE = "*/15 * * * *"         # Every 15 minutes
# SCHEDULE = "*/30 * * * *"         # Every 30 minutes
# SCHEDULE = "0 2 * * *"            # Every day at 02:00 AM
# SCHEDULE = "0 0 * * 0"            # Every Sunday at 00:00 (weekly)
# SCHEDULE = "@once"                # Run once only
# SCHEDULE = None                   # Manual trigger only (no auto-schedule)

# Maximum time a single Spark task is allowed to run before Airflow marks it failed
TASK_EXECUTION_TIMEOUT = timedelta(minutes=30)
# TASK_EXECUTION_TIMEOUT = timedelta(hours=1)
# TASK_EXECUTION_TIMEOUT = timedelta(hours=2)

# Optional: uncomment to enable email alerts (requires SMTP configured in Airflow)
# ALERT_EMAILS = ["your-email@example.com"]


# =============================================================================
# 2. CALLBACKS (Structured logging / hooks on task success or failure)
# =============================================================================

def on_task_failure(context: dict[str, Any]) -> None:
    """Log structured context when any task fails."""
    ti = context.get("task_instance")
    exception = context.get("exception")
    logger.error(
        "TASK FAILED | dag=%s | task=%s | run_id=%s | try=%s | error=%s",
        ti.dag_id if ti else "unknown",
        ti.task_id if ti else "unknown",
        context.get("run_id"),
        ti.try_number if ti else "unknown",
        exception,
    )
    # Optional: send Slack / Teams / Discord webhook alert here
    # requests.post("https://hooks.slack.com/services/...", json={"text": ...})


def on_dag_success(context: dict[str, Any]) -> None:
    """Log when the entire Bronze -> Silver -> Gold pipeline finishes."""
    logger.info(
        "PIPELINE SUCCEEDED | dag=%s | run_id=%s",
        context["dag"].dag_id,
        context.get("run_id"),
    )


# =============================================================================
# 3. DEFAULT TASK ARGUMENTS
# =============================================================================

default_args: dict[str, Any] = {
    "owner": "er-data-team",
    "depends_on_past": False,
    "retries": 2,
    # "retries": 0,                              # Disable automatic retries
    "retry_delay": timedelta(minutes=5),
    # "retry_delay": timedelta(minutes=1),       # Faster retry for dev/testing
    "retry_exponential_backoff": True,           # Wait longer on each retry
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": TASK_EXECUTION_TIMEOUT,
    "on_failure_callback": on_task_failure,
    # "email": ALERT_EMAILS,
    # "email_on_failure": True,
    # "email_on_retry": False,
}


# =============================================================================
# 4. DAG DEFINITION
# =============================================================================

DAG_DOCS = """
### ER Medallion ETL Pipeline
Orchestrates the batch Spark pipeline for the Emergency Room Data Warehouse:

1. **Bronze (`bronze.py`)**: Extracts tables from `er_operational_db` into `/opt/data/bronze/er_operational_db/`.
2. **Silver (`silver.py`)**: Cleans, deduplicates, and standardizes data into `/opt/data/silver/`.
3. **Gold (`gold.py`)**: Upserts dimensions and facts into PostgreSQL `er_data_warehouse`.
"""

with DAG(
    dag_id="er_medallion_pipeline",
    description="Orchestrates Bronze -> Silver -> Gold Spark ETL jobs",
    doc_md=DAG_DOCS,
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,                           # Prevent overlapping pipeline runs
    on_success_callback=on_dag_success,
    tags=["er", "spark", "medallion", "etl"],
) as dag:

    # ── Optional: Seed Operational DB from CSVs before Bronze ─────────────────
    # Uncomment this block (and add `seed_operational_db >>` below) if you want
    # Airflow to run load_dataset_to_operational_db.py as part of the pipeline.
    #
    # seed_operational_db = SparkSubmitOperator(
    #     task_id="seed_operational_db",
    #     application="/opt/spark-jobs/load_dataset_to_operational_db.py",
    #     conn_id="spark_default",
    #     name="airflow_seed_operational_db",
    # )

    # ── Stage 1: Bronze Layer (Operational DB -> Bronze Parquet) ──────────────
    bronze_extract = SparkSubmitOperator(
        task_id="bronze_extract",
        application="/opt/spark-jobs/bronze.py",
        conn_id="spark_default",
        name="airflow_bronze_extract",
        jars="/opt/spark/jars/postgresql-42.7.15.jar",
        # Optional Spark tuning (uncomment to override defaults):
        # driver_memory="512m",
        # executor_memory="512m",
        # total_executor_cores=2,
        # conf={"spark.sql.shuffle.partitions": "4"},
    )

    # ── Stage 2: Silver Layer (Bronze Parquet -> Cleaned Silver Parquet) ──────
    silver_transform = SparkSubmitOperator(
        task_id="silver_transform",
        application="/opt/spark-jobs/silver.py",
        conn_id="spark_default",
        name="airflow_silver_transform",
        # Optional Spark tuning:
        # driver_memory="512m",
        # executor_memory="1g",
        # total_executor_cores=2,
        # conf={"spark.sql.shuffle.partitions": "4"},
    )

    # ── Stage 3: Gold Layer (Silver Parquet -> PostgreSQL Star Schema) ────────
    gold_load = SparkSubmitOperator(
        task_id="gold_load",
        application="/opt/spark-jobs/gold.py",
        conn_id="spark_default",
        name="airflow_gold_load",
        jars="/opt/spark/jars/postgresql-42.7.15.jar",
        # Optional Spark tuning:
        # driver_memory="512m",
        # executor_memory="1g",
        # total_executor_cores=2,
    )

    # ── Task Dependencies ─────────────────────────────────────────────────────
    # Standard Medallion flow:
    bronze_extract >> silver_transform >> gold_load

    # If you uncommented `seed_operational_db` above, use this line instead:
    # seed_operational_db >> bronze_extract >> silver_transform >> gold_load
