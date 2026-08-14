"""Очищает raw-события клиентов и сохраняет их в Parquet."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date, to_timestamp


EVENT_TYPES = (
    "page_view",
    "product_view",
    "add_to_cart",
    "purchase",
    "email_open",
    "support_request",
)


def create_spark_session(app_name: str) -> SparkSession:
    """Создаёт SparkSession с настройками доступа к MinIO через S3A."""
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def clean_events(events: DataFrame) -> DataFrame:
    """Приводит raw-события к типам и удаляет некорректные записи и дубликаты."""
    # Явно приводим время к timestamp, чтобы Spark мог выполнять временные операции.
    typed = events.withColumn("event_time", to_timestamp(col("event_time")))

    # Оставляем только записи с обязательными идентификаторами и известным типом события.
    valid = typed.filter(
        col("event_id").isNotNull()
        & col("customer_id").isNotNull()
        & col("event_time").isNotNull()
        & col("event_type").isin(*EVENT_TYPES)
    )

    # Один event_id должен представлять одно событие даже при повторной загрузке raw.
    deduplicated = valid.dropDuplicates(["event_id"])

    # Добавляем дату partition и время обработки для аудита.
    return deduplicated.withColumn("event_date", to_date(col("event_time"))).withColumn(
        "processed_at", current_timestamp()
    )


def run(input_path: str, output_path: str, write_mode: str = "append") -> None:
    """Читает raw JSON из MinIO, очищает его и записывает processed Parquet."""
    spark = create_spark_session("clean-customer-events")
    try:
        # multiline нужен потому, что ingestion сохраняет список событий JSON-массивом.
        raw_events = spark.read.option("multiline", "true").json(input_path)
        cleaned_events = clean_events(raw_events)

        # Parquet хранит данные колонно и подходит для последующей Spark-аналитики.
        cleaned_events.write.mode(write_mode).partitionBy("event_date").parquet(output_path)
    finally:
        spark.stop()


def main() -> None:
    """Читает пути из аргументов и запускает Spark cleaning job."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="s3a://data-lake/raw/events/*/*.json")
    parser.add_argument("--output", default="s3a://data-lake/processed/events")
    parser.add_argument("--mode", choices=("append", "overwrite"), default="append")
    args = parser.parse_args()
    run(args.input, args.output, args.mode)


if __name__ == "__main__":
    main()
