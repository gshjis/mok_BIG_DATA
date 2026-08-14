"""Runs the Spark cleaning job after raw events are available in MinIO."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="clean_events_with_spark",
    description="Clean raw customer events and publish processed Parquet",
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(minutes=15),
    catchup=False,
    max_active_runs=1,
    tags=["spark", "etl", "processed"],
) as dag:
    clean_events = BashOperator(
        task_id="clean_events",
        bash_command="""
        spark-submit \
          --master spark://spark-master:7077 \
          --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
          --conf spark.hadoop.fs.s3a.access.key="$MINIO_ACCESS_KEY" \
          --conf spark.hadoop.fs.s3a.secret.key="$MINIO_SECRET_KEY" \
          --conf spark.hadoop.fs.s3a.path.style.access=true \
          --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
          --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
          /opt/airflow/spark_jobs/clean_events.py \
          --input s3a://data-lake/raw/events/*/*.json \
          --output s3a://data-lake/processed/events \
          --mode append
        """,
    )
