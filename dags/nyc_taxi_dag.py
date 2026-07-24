import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Resolve path inside the Docker container
WORKSPACE_ROOT = "/opt/airflow"
PYTHON_EXECUTABLE = "python"

# Define default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Define the DAG
with DAG(
    "nyc_taxi_medallion_pipeline",
    default_args=default_args,
    description="NYC Yellow Taxi ETLT Medallion Pipeline (Bronze -> Silver -> Gold) with Data Quality Gate",
    schedule_interval="@monthly",  # Scheduled to run once a month for incremental updates
    catchup=False,
    max_active_runs=1,
) as dag:

    # Task 1: Ingest/Download raw NYC taxi data from CDN
    task_download_data = BashOperator(
        task_id="download_nyc_taxi_data",
        bash_command=f'"{PYTHON_EXECUTABLE}" "{os.path.join(WORKSPACE_ROOT, "src", "ingestion", "download_nyc_taxi.py")}"',
        dag=dag,
    )

    # Task 2: Clean, validate, and transform raw data into Silver Delta table
    # DATA QUALITY GATE is integrated directly in bronze_to_silver.py:
    #   - Evaluates quality rules (null checks, domain values, date range, positive amounts)
    #   - Quarantines bad records to data/lakehouse/quarantine/ with violation reasons
    #   - Raises DataQualityValidationError (exit code 1) if retention rate < 90%
    #   - Airflow will mark this task RED on quality failure, blocking Silver-to-Gold
    # NOTE: retries=0 because data quality failures require human investigation,
    # not automatic retries which would produce the same result.
    task_bronze_to_silver = BashOperator(
        task_id="bronze_to_silver_transform",
        bash_command=f'"{PYTHON_EXECUTABLE}" "{os.path.join(WORKSPACE_ROOT, "src", "jobs", "bronze_to_silver.py")}"',
        retries=0,  # Data quality failures should not auto-retry
        dag=dag,
    )

    # Task 3: Load dimensions and fact table into Gold Layer (PostgreSQL & Delta Lake)
    # Pre-condition: Silver layer must contain > 0 records, otherwise exits with code 1
    task_silver_to_gold = BashOperator(
        task_id="silver_to_gold_load",
        bash_command=f'"{PYTHON_EXECUTABLE}" "{os.path.join(WORKSPACE_ROOT, "src", "jobs", "silver_to_gold.py")}"',
        dag=dag,
    )

    # Set workflow dependencies
    task_download_data >> task_bronze_to_silver >> task_silver_to_gold

