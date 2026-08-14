"""Periodically append synthetic customer activity to the operational database."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from mok_big_data.generator import run


def generate_incremental_batch() -> None:
    stats = run(mode="incremental", seed=int(datetime.utcnow().timestamp()), hours=24)
    print(f"Generated incremental source batch: {stats}")


with DAG(
    dag_id="generate_source_data",
    description="Generate a small incremental batch of customer activity",
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(minutes=15),
    catchup=False,
    max_active_runs=1,
    tags=["source", "generator"],
) as dag:
    generate_batch = PythonOperator(
        task_id="generate_incremental_batch",
        python_callable=generate_incremental_batch,
    )
