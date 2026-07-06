"""
Grid Pulse daily pipeline:

  1. Extract yesterday's EIA-930 data -> Bronze (local task, writes to a
     Databricks Volume path mounted as a normal filesystem path)
  2. Trigger a Databricks Job to run the bronze -> silver PySpark transform
  3. Run `dbt build` (silver -> gold + tests) against the Databricks SQL warehouse

Each step only proceeds if the previous one succeeds, so a failed dbt test
blocks the gold layer from being marked "refreshed" for that day.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

default_args = {
    "owner": "jerome",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="grid_pulse_daily",
    default_args=default_args,
    description="Daily EIA-930 grid data medallion pipeline",
    schedule_interval="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["grid-pulse", "medallion", "dbt", "databricks"],
) as dag:

    def run_extract(**context):
        from ingestion.eia_extract import main as extract_main

        run_date = context["ds"]  # YYYY-MM-DD, the DAG's logical date
        extract_main(start=run_date, end=run_date)

    extract_bronze = PythonOperator(
        task_id="extract_eia_bronze",
        python_callable=run_extract,
    )

    run_silver_job = DatabricksRunNowOperator(
        task_id="run_bronze_to_silver",
        databricks_conn_id="databricks_default",
        job_id=os.environ["DATABRICKS_JOB_ID"],
    )

    dbt_build = BashOperator(
        task_id="dbt_build_gold",
        bash_command=(
            "cd /opt/airflow/dbt/grid_pulse && "
            "dbt build --profiles-dir . --target prod"
        ),
    )

    extract_bronze >> run_silver_job >> dbt_build
