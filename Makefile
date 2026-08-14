SHELL := /bin/bash

COMPOSE := docker compose
PYTHON := PYTHONPATH=src poetry run python

# Export local settings to host-side Python commands as well as Compose.
-include .env
export AIRFLOW_UID AIRFLOW_PORT AIRFLOW_ADMIN_USERNAME AIRFLOW_ADMIN_PASSWORD
export MINIO_API_PORT MINIO_CONSOLE_PORT MINIO_ROOT_USER MINIO_ROOT_PASSWORD MINIO_BUCKET
export POSTGRES_USER POSTGRES_PASSWORD POSTGRES_DB
export SPARK_MASTER_PORT SPARK_MASTER_WEBUI_PORT

.PHONY: help env up wait-postgres wait-airflow down clean ps logs schema seed seed-if-empty seed-incremental ingest spark-build spark-clean dags trigger demo check test

help: ## Показать доступные команды
	@awk 'BEGIN {FS = ":.*##"; printf "Использование: make <команда>\n\nКоманды:\n"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

env: ## Создать локальный .env из шаблона
	@test -f .env || cp .env.example .env

up: env ## Собрать образы и запустить все сервисы Docker Compose
	$(COMPOSE) up -d --build

wait-postgres: ## Дождаться готовности PostgreSQL
	@for attempt in $$(seq 1 30); do \
		if $(COMPOSE) exec -T postgres pg_isready -U "$${POSTGRES_USER:-bigdata}" -d "$${POSTGRES_DB:-warehouse}" >/dev/null 2>&1; then \
			echo "PostgreSQL готов"; exit 0; \
		fi; \
		echo "Ожидание PostgreSQL ($$attempt/30)"; sleep 2; \
	done; \
	echo "PostgreSQL не стал готов вовремя"; exit 1

wait-airflow: ## Дождаться готовности Airflow Webserver
	@for attempt in $$(seq 1 60); do \
		if curl -fsS "http://localhost:$${AIRFLOW_PORT:-8080}/health" >/dev/null 2>&1; then \
			echo "Airflow готов"; exit 0; \
		fi; \
		echo "Ожидание Airflow ($$attempt/60)"; sleep 2; \
	done; \
	echo "Airflow не стал готов вовремя"; exit 1

down: ## Остановить контейнеры, сохранив volumes с данными
	$(COMPOSE) down

clean: ## Остановить контейнеры и удалить volumes с данными
	$(COMPOSE) down -v

ps: ## Показать состояние сервисов
	$(COMPOSE) ps

logs: ## Показать логи всех сервисов
	$(COMPOSE) logs -f --tail=100

schema: up wait-postgres ## Создать operational schema в PostgreSQL
	$(COMPOSE) exec -T postgres sh -lc 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < infra/postgres/init/02-create-operational-schema.sql

seed: up wait-postgres schema ## Создать исторический набор данных
	$(PYTHON) -m mok_big_data.generator --mode historical --customers 250 --days 120

seed-if-empty: up wait-postgres schema ## Создать историю только если operational database пустая
	@if [ "$$( $(COMPOSE) exec -T postgres sh -lc 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -Atc "SELECT COUNT(*) FROM source.customers"' | tr -d '\r\n' )" = "0" ]; then \
		echo "История не найдена, создаём initial batch"; \
		$(MAKE) seed; \
	else \
		echo "История уже существует, пропускаем initial batch"; \
	fi

seed-incremental: up wait-postgres schema ## Добавить один incremental batch
	$(PYTHON) -m mok_big_data.generator --mode incremental

ingest: up wait-postgres schema ## Перенести новые customer_events из PostgreSQL в MinIO raw
	$(PYTHON) -m mok_big_data.ingestion

spark-build: env ## Собрать Spark image с коннектором S3A
	$(COMPOSE) build spark-master spark-worker

spark-clean: up ## Очистить raw events и записать processed Parquet
	$(COMPOSE) exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
		--conf spark.hadoop.fs.s3a.access.key=$${MINIO_ROOT_USER:-minioadmin} \
		--conf spark.hadoop.fs.s3a.secret.key=$${MINIO_ROOT_PASSWORD:-minioadmin} \
		--conf spark.hadoop.fs.s3a.path.style.access=true \
		--conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
		--conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
		/opt/spark/jobs/clean_events.py

dags: up wait-airflow ## Показать DAG-и Airflow
	$(COMPOSE) exec airflow-scheduler airflow dags list

trigger: up wait-airflow ## Запустить DAG генерации данных и дождаться результата
	$(COMPOSE) exec airflow-scheduler airflow dags reserialize >/dev/null
	@run_id=manual-$$(date +%s); \
	$(COMPOSE) exec airflow-scheduler airflow dags unpause generate_source_data >/dev/null; \
	$(COMPOSE) exec airflow-scheduler airflow dags trigger generate_source_data --run-id $$run_id >/dev/null; \
	for attempt in $$(seq 1 60); do \
		state="$$( $(COMPOSE) exec -T airflow-scheduler airflow dags list-runs -d generate_source_data --output json 2>/dev/null | python -c 'import json, sys; runs=json.load(sys.stdin); print(next((r["state"] for r in runs if r["run_id"] == sys.argv[1]), "unknown"))' $$run_id )"; \
		case "$$state" in \
			success) echo "Airflow DAG $$run_id завершён успешно"; exit 0 ;; \
			failed|upstream_failed) echo "Airflow DAG $$run_id завершён со статусом $$state"; exit 1 ;; \
		esac; \
		sleep 2; \
	done; \
	echo "Airflow DAG $$run_id не завершился вовремя"; exit 1

demo: env ## Запустить полный локальный smoke test
	$(MAKE) up
	$(MAKE) schema
	$(MAKE) seed-if-empty
	$(MAKE) trigger
	$(MAKE) ingest
	$(MAKE) spark-clean
	@echo "Демонстрационный pipeline запущен"

test: ## Проверить синтаксис Python-кода
	$(PYTHON) -m compileall -q src dags

check: env ## Проверить Compose, Poetry и синтаксис проекта
	$(COMPOSE) config --quiet
	$(PYTHON) -m compileall -q src dags
	poetry check
