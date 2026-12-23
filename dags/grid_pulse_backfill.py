"""
Grid Pulse historical backfill (manual trigger only).

Splits a month range into one extract task per month (dynamic task mapping),
so a failed month retries on its own. After all months land in bronze, the
silver job (MERGE, idempotent) and dbt run once.
"""
import calendar
import os
from datetime import datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

DBT_TARGET = os.environ.get("DBT_TARGET", "dev")

with DAG(
    dag_id="grid_pulse_backfill",
    description="Month-by-month historical load of EIA-930 data",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    params={"start_month": "2025-01", "end_month": "2025-01"},
    tags=["grid-pulse", "backfill"],
) as dag:

    @task
    def month_windows(params=None):
        def parse(s):
            year, month = s.split("-")
            return int(year), int(month)

        y, m = parse(params["start_month"])
        end_y, end_m = parse(params["end_month"])
        windows = []
        while (y, m) <= (end_y, end_m):
            last_day = calendar.monthrange(y, m)[1]
            windows.append({"start": f"{y}-{m:02d}-01", "end": f"{y}-{m:02d}-{last_day}"})
            m += 1
            if m == 13:
                y, m = y + 1, 1
        return windows

    @task(retries=3, retry_delay=timedelta(minutes=2), max_active_tis_per_dag=1)
    def extract_month(window):
        from ingestion.eia_extract import main as extract_main

        extract_main(start=window["start"], end=window["end"])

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

    extract_month.expand(window=month_windows()) >> run_silver_job >> dbt_build