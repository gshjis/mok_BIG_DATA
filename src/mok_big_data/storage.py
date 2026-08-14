"""Небольшая обёртка над S3 API для работы с MinIO."""

from __future__ import annotations

import io
import json
import os
from datetime import datetime
from typing import Any

from minio import Minio
from minio.error import S3Error


def _json_default(value: Any) -> str:
    """Преобразует даты и остальные нестандартные значения в JSON-строки."""
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


class ObjectStorage:
    """Сохраняет JSON-объекты и watermark в MinIO."""

    def __init__(self) -> None:
        """Создаёт S3-клиент из переменных окружения."""
        endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")
        self.bucket = os.getenv("MINIO_BUCKET", "data-lake")
        self.client = Minio(
            endpoint,
            access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
            secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
            secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
        )

    def ensure_bucket(self) -> None:
        """Создаёт bucket, если он ещё не существует."""
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)

    def put_json(self, object_name: str, payload: Any) -> None:
        """Записывает Python-объект как JSON object в bucket."""
        body = json.dumps(payload, ensure_ascii=False, default=_json_default).encode("utf-8")
        self.client.put_object(
            self.bucket,
            object_name,
            io.BytesIO(body),
            length=len(body),
            content_type="application/json",
        )

    def get_json(self, object_name: str, default: Any = None) -> Any:
        """Читает JSON object или возвращает default, если object отсутствует."""
        try:
            response = self.client.get_object(self.bucket, object_name)
            try:
                return json.loads(response.read().decode("utf-8"))
            finally:
                response.close()
                response.release_conn()
        except S3Error as error:
            if error.code in {"NoSuchKey", "NoSuchObject", "NoSuchBucket"}:
                return default
            raise
