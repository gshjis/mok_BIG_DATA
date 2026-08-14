# mok-big-data

Учебный end-to-end проект для изучения современных подходов к построению data-платформы: ETL/ELT, Apache Airflow, Apache Spark, объектное хранилище, распределённая обработка и машинное обучение.

Проект моделирует аналитическую платформу интернет-магазина, которая собирает поведение клиентов и рассчитывает вероятность их оттока.

## Суть проекта

Главный бизнес-вопрос проекта:

> Какие клиенты с высокой вероятностью перестанут покупать в ближайшие 30 дней?

Платформа генерирует историю клиентов, заказов и событий, преобразует эту историю в признаки, обучает модель классификации и формирует ежедневный batch scoring.

Итогом обработки является аналитическая витрина с результатами:

```text
customer_id | snapshot_date | churn_probability | risk_segment | model_version
```

Пример результата:

```text
10042 | 2026-08-12 | 0.91 | high_risk | model_20260812_120000
10043 | 2026-08-12 | 0.18 | low_risk  | model_20260812_120000
```

Это не production-система и не готовый сервис рекомендаций. Это лабораторный стенд, в котором каждый слой можно изучать, ломать, перезапускать и расширять.

## Что демонстрирует проект

Проект связывает несколько разных классов задач:

- генерацию и накопление событий в operational database;
- инкрементальную загрузку данных;
- организацию data lake;
- очистку и типизацию данных;
- партиционирование файлов по датам;
- распределённую обработку через Spark;
- оркестрацию зависимостей через Airflow;
- построение признаков для ML;
- обучение и оценку модели;
- хранение артефактов моделей;
- batch scoring клиентов;
- проверки качества данных и результатов;
- повторные запуски, backfill и идемпотентность.

Основная учебная идея — показать различие ролей инструментов:

| Инструмент | Роль в проекте |
|---|---|
| PostgreSQL | Operational source и аналитическая serving-витрина |
| MinIO | S3-подобное объектное хранилище и data lake |
| Apache Spark | Очистка, агрегации, feature engineering и ML-обработка |
| Apache Airflow | Планирование, зависимости, retries, логи и backfill |
| Spark MLlib | Обучение baseline-модели оттока |
| Python | Генератор исходных данных, вспомогательная логика и тесты |
| Parquet | Колонночный формат хранения обработанных данных |

## Архитектура

```text
Генератор событий
        │
        ▼
PostgreSQL source
        │
        │ ingestion
        ▼
MinIO raw layer
        │
        │ Spark cleaning
        ▼
MinIO processed layer
        │
        │ Spark feature engineering
        ▼
MinIO features и labels
        │
        ├──────────────► Spark ML training ───► MinIO models
        │
        └──────────────► Batch scoring ───────► PostgreSQL mart

Airflow управляет всеми периодическими этапами.
```

Инфраструктурное описание находится в [`docker-compose.yml`](docker-compose.yml).

## Operational database

Исходная модель данных описана в [`02-create-operational-schema.sql`](infra/postgres/init/02-create-operational-schema.sql).

В схеме `source` находятся следующие сущности.

### Клиенты

Таблица `source.customers` содержит:

- идентификатор клиента;
- дату регистрации;
- страну;
- возраст;
- пол;
- канал привлечения;
- premium-статус;
- скрытую вероятность оттока, используемую только генератором для создания реалистичного поведения.

### Товары

Таблица `source.products` содержит категории и цены товаров.

### Заказы

Таблицы `source.orders` и `source.order_items` моделируют заказы, их статусы, товары, количества и суммы.

### События клиентов

Таблица `source.customer_events` содержит поведенческие события:

- `page_view`;
- `product_view`;
- `add_to_cart`;
- `purchase`;
- `email_open`;
- `support_request`.

Каждое событие имеет клиента, время, сессию, устройство и, если применимо, товар.

### Batch-и генератора

Таблица `source.generator_batches` хранит историю запусков генератора: режим, время, количество добавленных клиентов, заказов и событий.

Это позволяет увидеть разницу между полной исторической загрузкой и incremental batch-ами.

## Генератор данных

Генератор расположен в [`generator.py`](src/mok_big_data/generator.py).

Он поддерживает два режима:

### Historical mode

Создаёт начальную историю за заданное количество дней:

- клиентов;
- товаров;
- заказов;
- событий поведения.

Активность клиентов зависит от индивидуальной propensity к оттоку. Благодаря этому исторические данные содержат обучаемую закономерность, а не полностью случайный шум.

### Incremental mode

Добавляет небольшой новый batch событий и заказов за последний период. Этот режим используется DAG-ом [`generate_source_data_dag.py`](dags/generate_source_data_dag.py).

DAG запускается периодически и показывает типичный сценарий поступления новых данных в operational database.

## Airflow

Airflow отвечает не за саму обработку больших объёмов данных, а за управление workflow.

В проекте Airflow должен координировать следующие процессы:

```text
generate source data
        │
        ▼
ingest PostgreSQL to MinIO
        │
        ▼
clean raw data with Spark
        │
        ▼
build customer features
        │
        ├──────────────► train churn model
        │
        └──────────────► score customers
```

На текущем этапе реализован и проверен генераторный DAG [`generate_source_data_dag.py`](dags/generate_source_data_dag.py). Остальные DAG-и являются следующими этапами расширения проекта.

Airflow используется для демонстрации:

- расписаний;
- зависимостей задач;
- состояния task instance;
- retries;
- timeout;
- логирования;
- ручного запуска;
- backfill;
- идемпотентных повторных запусков.

## Data lake в MinIO

MinIO имитирует S3-подобное объектное хранилище. Планируемая структура bucket-а:

```text
data-lake/
├── raw/
│   ├── customers/
│   ├── orders/
│   └── events/
├── processed/
│   ├── customers/
│   ├── orders/
│   └── events/
├── features/
│   └── customer_churn/
├── labels/
├── models/
├── predictions/
└── rejected/
```

### Слои

`raw` — данные в максимально близком к источнику виде.

`processed` — очищенные данные с нормализованными типами и удалёнными дубликатами.

`features` — признаки клиентов на конкретную snapshot-дату.

`labels` — target оттока, рассчитанный для исторических периодов.

`models` — сохранённые модели, версии и метрики обучения.

`predictions` — результаты batch scoring.

`rejected` — записи, которые не прошли проверки качества.

Обработанные данные предполагается хранить в Parquet с partitioning по дате:

```text
features/customer_churn/snapshot_date=2026-08-12/
```

Такой layout демонстрирует partition pruning и обработку только нужных периодов.

## Spark processing

Spark jobs будут отделены от Airflow DAG-ов. Airflow запускает и контролирует Spark, а Spark выполняет вычисления.

Основные планируемые jobs:

### [`clean_events.py`](spark_jobs/clean_events.py)

Отвечает за:

- чтение raw JSON или Parquet;
- явное описание schema;
- преобразование типов;
- нормализацию timestamp;
- удаление дубликатов;
- проверку null;
- разделение корректных и rejected-записей.

### [`build_churn_features.py`](spark_jobs/build_churn_features.py)

Строит признаки клиентов:

```text
days_since_last_purchase
purchases_7d
purchases_30d
revenue_30d
average_order_value
sessions_30d
product_views_30d
cart_additions_30d
refunds_90d
support_requests_30d
customer_lifetime_days
```

На этом этапе демонстрируются `groupBy`, joins, оконные функции, временные диапазоны, repartition и работа с Parquet.

### [`build_churn_labels.py`](spark_jobs/build_churn_labels.py)

Строит label по правилу:

```text
churn = 1, если после snapshot_date клиент не совершил покупку 30 дней
churn = 0, если за следующие 30 дней была хотя бы одна покупка
```

Признаки должны использовать только данные до `snapshot_date`. Это отдельная учебная тема про data leakage.

## Machine learning

Целевая ML-задача — бинарная классификация клиентов:

```text
0 — клиент продолжил покупать
1 — клиент ушёл в течение следующего окна
```

В качестве baseline планируется Spark MLlib Logistic Regression. Затем её можно сравнить с Random Forest.

Процесс обучения:

```text
historical features + labels
            │
            ▼
time-based train/validation split
            │
            ▼
model training
            │
            ▼
evaluation
            │
            ▼
model artifact + metrics
```

Для оценки используются:

- ROC-AUC;
- PR-AUC;
- precision;
- recall;
- F1;
- confusion matrix.

Важны временное разделение выборки и контроль дисбаланса классов. Случайное перемешивание всей истории может привести к утечке будущей информации.

Планируемый job обучения — [`train_churn_model.py`](spark_jobs/train_churn_model.py).

## Batch scoring

Job [`score_churn.py`](spark_jobs/score_churn.py) будет использовать активную модель для текущих признаков клиентов.

Каждому клиенту присваивается вероятность оттока и сегмент риска:

```text
probability >= 0.80 → high_risk
probability >= 0.50 → medium_risk
иначе              → low_risk
```

Результат должен сохраняться одновременно:

- в MinIO как исторический prediction batch;
- в PostgreSQL как serving-витрина для аналитических запросов.

Это показывает отличие model artifact от prediction data и online serving layer.

## Аналитическая витрина

В PostgreSQL планируется схема `warehouse` с таблицами:

### `warehouse.customer_features`

Текущие признаки клиентов.

### `warehouse.churn_predictions`

Вероятности оттока, риск-сегменты, версии моделей и время scoring.

### `warehouse.model_runs`

История обучения, версии моделей и метрики.

### `warehouse.data_quality_results`

Результаты проверок данных.

### `warehouse.customer_risk_summary`

Удобная аналитическая витрина для SQL-запросов:

```text
customer_id
country
is_premium
last_purchase_date
revenue_30d
purchases_30d
churn_probability
risk_segment
```

## Проверки качества

Data quality слой должен проверять:

- уникальность `event_id`;
- наличие обязательных полей;
- допустимость цен и количеств;
- существование клиента и товара для каждой ссылки;
- отсутствие пустых partitions;
- количество rejected-записей;
- полноту признаков;
- покрытие scoring по активным клиентам;
- диапазон model probabilities;
- резкие изменения распределения признаков.

Это демонстрирует, что успешное завершение Spark job ещё не означает качественный результат.

## Учебные эксперименты

Проект предназначен для последовательного изучения.

### Эксперимент 1. Operational data

Изучить таблицы клиентов, заказов и событий, сравнить исторический batch и incremental batch.

### Эксперимент 2. Инкрементальная загрузка

Обработать только новые строки, использовать watermark и проверить повторный запуск.

### Эксперимент 3. Raw и processed

Сравнить исходные JSON с очищенными Parquet и исследовать partition layout.

### Эксперимент 4. Spark execution

Изучить stages, tasks, partitions, shuffle, `repartition` и `coalesce`.

### Эксперимент 5. Feature engineering

Проверить временные окна и убедиться, что признаки не используют будущее.

### Эксперимент 6. Churn model

Сравнить Logistic Regression и Random Forest по нескольким метрикам.

### Эксперимент 7. Airflow orchestration

Сломать отдельную задачу, посмотреть retry, логи и повторный запуск с нужного этапа.

### Эксперимент 8. Backfill

Удалить один partition и восстановить его повторным запуском за конкретную дату.

### Эксперимент 9. Data drift

Изменить генератор так, чтобы поведение клиентов стало другим, и проверить изменение распределения признаков и качества модели.

### Эксперимент 10. MinIO и HDFS

Сравнить объектное хранилище MinIO с отдельным HDFS-профилем и изучить различия между S3 API и распределённой файловой системой.

## Текущее состояние

Уже реализованы:

- локальная Docker Compose-инфраструктура;
- PostgreSQL operational schema;
- генератор исторических данных;
- генератор incremental batch-ей;
- Airflow DAG генерации событий;
- Python ingestion из PostgreSQL в MinIO raw;
- watermark для incremental ingestion;
- Airflow DAG ingestion;
- Spark cleaning job;
- запись processed Parquet в MinIO;
- запуск Spark job из Airflow;
- сохранение данных о batch-ах;
- документация первого этапа.

Следующие этапы проекта:

1. customer feature engineering;
2. labels для исторического обучения;
3. обучение и сохранение churn-модели;
4. batch scoring;
5. аналитическая витрина и data quality DAG.

## Структура репозитория

```text
├── dags/
│   ├── generate_source_data_dag.py
│   ├── ingest_events_to_minio_dag.py
│   └── clean_events_spark_dag.py
├── spark_jobs/
│   └── clean_events.py
├── src/mok_big_data/
│   ├── generator.py
│   ├── storage.py
│   └── ingestion.py
├── infra/airflow/
│   └── Dockerfile
├── infra/spark/
│   └── Dockerfile
├── infra/postgres/init/
│   ├── 01-create-airflow-db.sql
│   └── 02-create-operational-schema.sql
├── tests/
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

Проект специально развивается поэтапно: сначала создаётся понятный источник данных, затем вокруг него добавляются data lake, распределённые вычисления, оркестрация и ML-процесс. Благодаря этому каждый следующий слой можно исследовать отдельно и затем рассматривать как часть единого pipeline.

## MinIO и первый ETL-этап

MinIO — локальное S3-подобное объектное хранилище. В отличие от PostgreSQL, оно не хранит данные как таблицы и строки. Оно хранит объекты внутри bucket-а по ключам:

```text
bucket: data-lake
key:    raw/events/event_date=2026-08-13/batch_id=...json
```

Философия object storage:

- данные читаются и записываются как целые объекты;
- объект после записи обычно не изменяется, а новая версия записывается отдельно;
- структура каталогов является частью object key;
- крупные наборы разбиваются на независимые файлы;
- вычисления отделены от хранения;
- одинаковое API можно использовать для локального MinIO и облачных S3-хранилищ.

Первый ingestion-этап реализован в [`storage.py`](src/mok_big_data/storage.py) и [`ingestion.py`](src/mok_big_data/ingestion.py):

```text
PostgreSQL source.customer_events
        ↓
read rows after watermark
        ↓
group rows by event_date
        ↓
write immutable JSON objects
        ↓
MinIO data-lake/raw/events/
```

`ingestion.py` хранит watermark отдельным объектом в `metadata/watermarks/customer_events.json`. Поэтому следующий запуск читает только события новее последнего успешно выгруженного времени.

Airflow DAG [`ingest_events_to_minio_dag.py`](dags/ingest_events_to_minio_dag.py) периодически запускает этот Python ingestion. DAG [`clean_events_spark_dag.py`](dags/clean_events_spark_dag.py) затем запускает Spark job, который читает raw-объекты и записывает processed Parquet.

Для воспроизводимого локального сценария используется [`Makefile`](Makefile):

```text
make demo
```

Цель `demo` создаёт `.env`, собирает образы, запускает сервисы, применяет схему, создаёт историю, выполняет ingestion и Spark cleaning. Отдельные этапы можно запускать через `make seed`, `make ingest` и `make spark-clean`.
