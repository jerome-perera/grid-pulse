"""
Grid Pulse daily pipeline:

  1. Extract the last five days' EIA-930 data -> Bronze (local task, writes to a
     Databricks Volume path mounted as a normal filesystem path)
  2. Trigger a Databricks Job to run the bronze -> silver PySpark transform
  3. Run `dbt build` (silver -> gold + tests) against the Databricks SQL warehouse

Each step only proceeds if the previous one succeeds, so a failed dbt test
blocks the gold layer from being marked "refreshed" for that day.
"""
import os
from datetime import date, datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DBT_TARGET = os.environ.get("DBT_TARGET", "dev")    # dev for testing, switch to prod after first clean run

default_args = {
    "owner": "jerome",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="grid_pulse_daily",
    default_args=default_args,
    description="Daily EIA-930 grid data medallion pipeline",
    schedule="0 10 * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    params={"start": "", "end": ""},   # set both for a manual backfill window
    tags=["grid-pulse", "medallion", "dbt", "databricks"],
) as dag:

    def run_extract(**context):
        from ingestion.eia_extract import main as extract_main
        p = context["params"]
        if p.get("start") and p.get("end"):
            extract_main(start=p["start"], end=p["end"])
        else:
            today = date.today()
            extract_main(
                start=(today - timedelta(days=5)).isoformat(),
                end=(today - timedelta(days=1)).isoformat(),
            )

    extract_bronze = PythonOperator(
        task_id="extract_eia_bronze",
        python_callable=run_extract,
    )

    run_silver_job = DatabricksRunNowOperator(
        task_id="run_bronze_to_silver",
        databricks_conn_id="databricks_default",
        job_id=int(os.environ["DATABRICKS_JOB_ID"]),
    )

    dbt_build = BashOperator(
        task_id="dbt_build_gold",
        bash_command=(
            "cd /opt/airflow/dbt/grid_pulse && "
            f"/home/airflow/dbt-venv/bin/dbt build --profiles-dir . --target {DBT_TARGET}"
        ),
    )

    extract_bronze >> run_silver_job >> dbt_build
