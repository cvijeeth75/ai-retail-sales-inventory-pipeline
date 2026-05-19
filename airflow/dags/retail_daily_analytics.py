"""Airflow DAG for retail daily analytics pipeline.

Place this file under your Airflow `dags/` folder. Assumes the repo
is on PYTHONPATH and that AWS / DB credentials are exposed via Airflow
Variables or env vars on the worker.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="retail_daily_analytics",
    description="Bronze->Silver->Gold->KPIs->AI summary",
    schedule_interval="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["retail", "analytics", "ai"],
) as dag:

    init_warehouse = BashOperator(
        task_id="init_warehouse",
        bash_command=(
            "psql \"$RETAIL_DW_URL\" -f $REPO_ROOT/sql/ddl/01_star_schema.sql"
        ),
    )

    run_pipeline = BashOperator(
        task_id="run_pipeline",
        bash_command="cd $REPO_ROOT && python -m src.run_pipeline --config configs/pipeline.yaml",
    )

    init_warehouse >> run_pipeline
