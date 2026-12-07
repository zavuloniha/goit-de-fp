from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator
)

# Налаштування DAG
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

with DAG(
    dag_id="project_solution",
    default_args=default_args,
    description="Olympic athletes Batch Data Lake ETL pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["final_project", "spark", "datalake"]
) as dag:

    # Етап 1. Landing -> Bronze
    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application="/app/part2_batch/landing_to_bronze.py",
        conn_id="spark_default",
        verbose=True
    )

    # Етап 2. Bronze -> Silver
    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/app/part2_batch/bronze_to_silver.py",
        conn_id="spark_default",
        verbose=True
    )

    # Етап 3. Silver -> Gold
    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="/app/part2_batch/silver_to_gold.py",
        conn_id="spark_default",
        verbose=True
    )

    # Етап 4. Визначення послідовності виконання
    landing_to_bronze >> bronze_to_silver >> silver_to_gold