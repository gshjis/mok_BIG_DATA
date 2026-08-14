"""Periodically copies new PostgreSQL events into the MinIO raw layer."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from mok_big_data.ingestion import ingest_events


def run_ingestion() -> None:
    """Запускает incremental ingestion событий в MinIO."""
    stats = ingest_events()
    print(f"Ingested events into MinIO raw: {stats}")


with DAG(
    dag_id="ingest_events_to_minio",
    description="Copy new customer events from PostgreSQL to MinIO raw",
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(minutes=15),
    catchup=False,
    max_active_runs=1,
    tags=["ingestion", "minio", "raw"],
) as dag:
    ingest_events_task = PythonOperator(
        task_id="ingest_events",
        python_callable=run_ingestion,
    )
