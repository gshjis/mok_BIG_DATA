"""Генерирует реалистичные тестовые данные для учебного проекта."""

from __future__ import annotations

import argparse
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values, register_uuid

register_uuid()


COUNTRIES = ("RU", "KZ", "BY", "AM", "GE")
CHANNELS = ("organic", "search", "social", "email", "partner")
CATEGORIES = ("electronics", "home", "books", "sport", "beauty", "clothing")
EVENT_TYPES = ("page_view", "product_view", "add_to_cart", "email_open", "support_request")
DEVICES = ("mobile", "desktop", "tablet")


def connection_from_env():
    """Создаёт подключение к PostgreSQL из переменных окружения."""
    # Читаем параметры подключения: внутри Docker host — имя сервиса, локально — localhost.
    return psycopg2.connect(
        host=os.getenv("SOURCE_DB_HOST", os.getenv("DB_HOST", "localhost")),
        port=int(os.getenv("SOURCE_DB_PORT", os.getenv("DB_PORT", "5432"))),
        dbname=os.getenv("SOURCE_DB_NAME", os.getenv("POSTGRES_DB", "warehouse")),
        user=os.getenv("SOURCE_DB_USER", os.getenv("POSTGRES_USER", "bigdata")),
        password=os.getenv("SOURCE_DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "bigdata")),
    )


def insert_rows(cursor, query: str, rows: list[tuple]) -> None:
    """Пакетно вставляет подготовленные строки в базу данных."""
    # Пустой список не отправляем в базу, чтобы не выполнять бессмысленный запрос.
    if rows:
        # Один batch эффективнее большого количества отдельных INSERT-запросов.
        execute_values(cursor, query, rows, page_size=1000)


def seed_reference_data(cursor, rng: random.Random, products_count: int) -> list[tuple]:
    """Создаёт товары, если справочник товаров ещё пуст."""
    # Сначала читаем справочник, чтобы повторно не создавать уже существующие товары.
    cursor.execute("SELECT product_id, price FROM source.products ORDER BY product_id")
    products = cursor.fetchall()
    if products:
        return products

    # Создаём искусственный каталог с категориями и случайными ценами.
    rows = [
        (category, Decimal(str(round(rng.uniform(5, 500), 2))))
        for category in (CATEGORIES[i % len(CATEGORIES)] for i in range(products_count))
    ]
    insert_rows(
        cursor,
        "INSERT INTO source.products (category, price) VALUES %s RETURNING product_id, price",
        rows,
    )
    # Возвращаем созданные товары вместе с назначенными базой идентификаторами.
    return cursor.fetchall()


def seed_historical(cursor, rng: random.Random, customers_count: int, days: int) -> dict:
    """Создаёт исторические данные клиентов, заказов и событий."""
    # Исторический batch разрешён только для пустой базы клиентов.
    cursor.execute("SELECT COUNT(*) FROM source.customers")
    if cursor.fetchone()[0]:
        raise RuntimeError("Historical data already exists; use --mode incremental or reset the database.")

    # Сначала подготавливаем справочник товаров, на который будут ссылаться события и заказы.
    products = seed_reference_data(cursor, rng, products_count=60)
    now = datetime.now(timezone.utc)
    customer_rows = []
    propensity_by_customer = {}
    # Формируем клиентов и сохраняем их склонность к оттоку для генерации поведения.
    for customer_id in range(1, customers_count + 1):
        propensity = round(rng.betavariate(2, 5), 4)
        propensity_by_customer[customer_id] = propensity
        customer_rows.append(
            (
                customer_id,
                (now - timedelta(days=rng.randint(days, days + 180))).date(),
                rng.choice(COUNTRIES),
                rng.randint(18, 75),
                rng.choice(("female", "male", "unknown")),
                rng.choice(CHANNELS),
                rng.random() < 0.15,
                propensity,
            )
        )
    insert_rows(
        cursor,
        """INSERT INTO source.customers
        (customer_id, registration_date, country, age, gender, acquisition_channel,
         is_premium, churn_propensity) VALUES %s""",
        customer_rows,
    )

    # Накапливаем связанные записи в памяти, чтобы вставить их пакетами после генерации.
    order_rows = []
    item_rows = []
    event_rows = []
    product_ids = [product_id for product_id, _ in products]
    prices = dict(products)
    start = now - timedelta(days=days)
    # Проходим по каждому клиенту и каждому историческому дню.
    for customer_id, propensity in propensity_by_customer.items():
        for day in range(days):
            # Чем выше склонность к оттоку, тем ниже вероятность активности клиента.
            activity = max(0.04, 0.42 - propensity * 0.30)
            if rng.random() > activity:
                continue
            event_time = start + timedelta(days=day, hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
            product_id = rng.choice(product_ids)
            session_id = uuid.uuid4()
            # Активный клиент сначала просматривает товар, а затем может добавить его в корзину.
            event_rows.append((uuid.uuid4(), customer_id, "product_view", event_time, product_id, session_id, rng.choice(DEVICES)))
            if rng.random() < 0.35:
                event_rows.append((uuid.uuid4(), customer_id, "add_to_cart", event_time + timedelta(minutes=3), product_id, session_id, rng.choice(DEVICES)))
            if rng.random() < max(0.04, 0.25 - propensity * 0.12):
                # Часть активностей завершается покупкой и создаёт заказ с позицией товара.
                order_id = uuid.uuid4()
                quantity = rng.randint(1, 3)
                unit_price = prices[product_id]
                order_rows.append((order_id, customer_id, event_time + timedelta(minutes=7), "completed", unit_price * quantity))
                item_rows.append((order_id, product_id, quantity, unit_price))
                event_rows.append((uuid.uuid4(), customer_id, "purchase", event_time + timedelta(minutes=7), product_id, session_id, "mobile"))

    # Сохраняем сначала заказы и позиции, затем события клиентов.
    insert_rows(cursor, "INSERT INTO source.orders (order_id, customer_id, order_time, status, total_amount) VALUES %s", order_rows)
    insert_rows(cursor, "INSERT INTO source.order_items (order_id, product_id, quantity, unit_price) VALUES %s", item_rows)
    insert_rows(cursor, "INSERT INTO source.customer_events (event_id, customer_id, event_type, event_time, product_id, session_id, device) VALUES %s", event_rows)
    return {"customers": len(customer_rows), "orders": len(order_rows), "events": len(event_rows)}


def append_incremental(cursor, rng: random.Random, hours: int) -> dict:
    """Добавляет небольшой инкрементальный batch новых событий и заказов."""
    # Для incremental batch нужны уже созданные клиенты и товары.
    cursor.execute("SELECT customer_id, churn_propensity FROM source.customers ORDER BY customer_id")
    customers = cursor.fetchall()
    cursor.execute("SELECT product_id, price FROM source.products ORDER BY product_id")
    products = cursor.fetchall()
    if not customers or not products:
        raise RuntimeError("Run historical generation before incremental generation.")

    now = datetime.now(timezone.utc)
    # Новые записи сначала накапливаем в памяти, затем отправляем в PostgreSQL пакетами.
    event_rows = []
    order_rows = []
    item_rows = []
    for customer_id, propensity in customers:
        # Каждый клиент получает шанс проявить активность в текущем временном окне.
        if rng.random() > max(0.05, 0.35 - float(propensity) * 0.25):
            continue
        product_id, price = rng.choice(products)
        event_time = now - timedelta(minutes=rng.randint(0, hours * 60))
        session_id = uuid.uuid4()
        # Создаём одно новое поведенческое событие клиента.
        event_rows.append((uuid.uuid4(), customer_id, rng.choice(EVENT_TYPES), event_time, product_id, session_id, rng.choice(DEVICES)))
        if rng.random() < max(0.03, 0.18 - float(propensity) * 0.10):
            # Иногда поведенческое событие приводит к покупке.
            order_id = uuid.uuid4()
            quantity = rng.randint(1, 2)
            order_rows.append((order_id, customer_id, event_time, "completed", price * quantity))
            item_rows.append((order_id, product_id, quantity, price))
            event_rows.append((uuid.uuid4(), customer_id, "purchase", event_time, product_id, session_id, "mobile"))

    insert_rows(cursor, "INSERT INTO source.orders (order_id, customer_id, order_time, status, total_amount) VALUES %s", order_rows)
    insert_rows(cursor, "INSERT INTO source.order_items (order_id, product_id, quantity, unit_price) VALUES %s", item_rows)
    insert_rows(cursor, "INSERT INTO source.customer_events (event_id, customer_id, event_type, event_time, product_id, session_id, device) VALUES %s", event_rows)
    return {"customers": 0, "orders": len(order_rows), "events": len(event_rows)}


def run(
    mode: str,
    seed: int,
    customers_count: int = 250,
    days: int = 120,
    hours: int = 24,
) -> dict:
    """Запускает выбранный режим генерации и записывает статистику batch-а."""
    # Фиксированный seed делает тестовую генерацию воспроизводимой.
    rng = random.Random(seed)
    started_at = datetime.now(timezone.utc)
    # Контекст connection и cursor автоматически закроет ресурсы и зафиксирует транзакцию.
    with connection_from_env() as connection:
        with connection.cursor() as cursor:
            # Выбираем полную историческую или небольшую incremental-генерацию.
            stats = seed_historical(cursor, rng, customers_count, days) if mode == "historical" else append_incremental(cursor, rng, hours)
            # Сохраняем служебную статистику запуска для аудита и отладки pipeline.
            cursor.execute(
                """INSERT INTO source.generator_batches
                (batch_id, mode, started_at, finished_at, customers_created, orders_created, events_created)
                VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (uuid.uuid4(), mode, started_at, datetime.now(timezone.utc), stats["customers"], stats["orders"], stats["events"]),
            )
    return stats


def main() -> None:
    """Разбирает аргументы командной строки и запускает генератор."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("historical", "incremental"), default="historical")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--customers", type=int, default=250)
    parser.add_argument("--days", type=int, default=120)
    parser.add_argument("--hours", type=int, default=24)
    args = parser.parse_args()
    print(run(args.mode, args.seed, args.customers, args.days, args.hours))


if __name__ == "__main__":
    main()
