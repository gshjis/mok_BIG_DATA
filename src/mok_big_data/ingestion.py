"""Выгружает новые события из PostgreSQL в raw layer MinIO."""

from __future__ import annotations

import argparse
import os
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from mok_big_data.generator import connection_from_env
from mok_big_data.storage import ObjectStorage


WATERMARK_OBJECT = "metadata/watermarks/customer_events.json"


def _read_events(cursor, watermark: str | None) -> list[dict]:
    """Читает события новее watermark и превращает строки PostgreSQL в словари."""
    if watermark:
        cursor.execute(
            """SELECT event_id, customer_id, event_type, event_time, product_id, session_id, device
               FROM source.customer_events
               WHERE event_time > %s
               ORDER BY event_time, event_id""",
            (watermark,),
        )
    else:
        cursor.execute(
            """SELECT event_id, customer_id, event_type, event_time, product_id, session_id, device
               FROM source.customer_events
               ORDER BY event_time, event_id"""
        )

    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def ingest_events() -> dict[str, int]:
    """Инкрементально переносит customer_events из PostgreSQL в MinIO raw."""
    storage = ObjectStorage()
    storage.ensure_bucket()
    previous = storage.get_json(WATERMARK_OBJECT, default={})
    watermark = previous.get("event_time")

    with connection_from_env() as connection:
        with connection.cursor() as cursor:
            events = _read_events(cursor, watermark)

    if not events:
        return {"events": 0, "objects": 0}

    # Группируем строки по дате: это физическое partitioning raw-слоя.
    events_by_date = defaultdict(list)
    for event in events:
        event_date = event["event_time"].date().isoformat()
        events_by_date[event_date].append(event)

    # Сохраняем immutable raw batch-и, не изменяя уже записанные объекты.
    batch_id = uuid.uuid4().hex
    for event_date, date_events in events_by_date.items():
        object_name = f"raw/events/event_date={event_date}/batch_id={batch_id}.json"
        storage.put_json(object_name, date_events)

    # Watermark обновляем только после успешной записи всех raw-объектов.
    latest_event_time = max(event["event_time"] for event in events).astimezone(timezone.utc).isoformat()
    storage.put_json(
        WATERMARK_OBJECT,
        {"event_time": latest_event_time, "updated_at": datetime.now(timezone.utc).isoformat()},
    )
    return {"events": len(events), "objects": len(events_by_date)}


def main() -> None:
    """Запускает incremental ingestion из командной строки."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    print(ingest_events())


if __name__ == "__main__":
    main()
