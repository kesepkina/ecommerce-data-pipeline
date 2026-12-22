# Training

Локальный стенд data engineering на Docker Compose. Это учебная база: сервисы уже связаны, данные гоняются по готовому маршруту, свой проект собирается заменой источника, схемы и DAG.

## Что здесь происходит

Рабочий сценарий — синтетические продажи.

1. Раз в минуту DAG `sales_generator` внутри контейнера Spark запускает `scripts/sales_producer_batch.py` и кладёт 10 JSON-сообщений в топик Kafka `product_sales`.
2. Тот же DAG триггерит `sales_pipeline`.
3. `scripts/kafka_to_s3_batch.py` (Spark Structured Streaming, `trigger(once=True)`) читает топик и пишет Parquet в Garage S3: `s3a://bucket/kafka_output`.
4. `scripts/s3_to_clickhouse.py` читает эти файлы, отбрасывает уже загруженные `event_id` и вставляет новые строки в ClickHouse: база `sales`, таблица `raw_sales`.

Сообщение о продаже: `event_id`, `event_time`, `product_id`, `product_name`, `category`, `price`, `quantity`, `customer_id`, `country`.

Рядом лежит второй, ручной контур (команды в `ИНСТРУКЦИИ/запуск_пайплайнов.md`):

- пакетно: таблица `orders` в Postgres → `scripts/pg_to_s3.py` → `s3a://bucket/batch_output/`;
- CDC: Debezium (`pg-connector.json`) читает WAL Postgres и публикует изменения `public.orders` в топик `pg.public.orders`;
- бесконечный продюсер с хоста: `python scripts/sales_producer.py` (брокер `localhost:29092`, тот же топик `product_sales`).

`scripts/kafka_to_s3.py` — тот же разбор `product_sales`, но стрим без остановки (`awaitTermination`), его запускают руками, не из DAG.

## Сервисы

| Сервис | Зачем | Адрес |
| --- | --- | --- |
| postgres-dwh | Источник для JDBC и Debezium (`olist`, WAL `logical`) | `localhost:5433`, креды в `.env` |
| Kafka + Zookeeper | Очередь событий | с хоста `localhost:29092`, из сети Docker `kafka:9092` |
| Debezium Connect | CDC из Postgres | `localhost:8083` |
| Kafka UI | Топики и коннекторы | http://localhost:8082 |
| Garage S3 | Озеро, Parquet | API `localhost:9002`, admin UI http://localhost:3903, креды в `.env` |
| ClickHouse | Витрина для аналитики | HTTP `8123`, native `9000`, пользователь `default`, пароль пустой |
| Airflow 3 | Оркестрация (`api-server`, scheduler, dag-processor) | http://localhost:8080, креды в `.env` |
| Spark | Мастер, на нём крутятся `spark-submit` | UI http://localhost:8081 |
| Jupyter | Ноутбуки рядом со Spark | http://localhost:8889, токен в `.env` |
| Superset | Дашборды поверх ClickHouse | http://localhost:8088, сначала инициализация из `ИНСТРУКЦИИ` |
| dbt | Заготовка трансформаций в ClickHouse | контейнер просто живёт (`sleep infinity`), модель — `hello_world` |

Все контейнеры в сети `de_net`. Scheduler Airflow видит Docker-сокет хоста и вызывает `docker exec spark ...`, поэтому Spark-джобы стартуют из DAG, а не из Python-кода Airflow.

## Папки

- `docker-compose.yml`, `Dockerfile.*` — стек.
- `dags/` — `sales_generator`, `sales_pipeline`, плюс `test_dag` (проверка, что Airflow жив).
- `scripts/` — продюсеры и Spark-джобы. Менять схему и пути данных нужно здесь.
- `spark/jars/` — JDBC и S3/Kafka-клиенты, без них `spark-submit` не поднимется.
- `pg-connector.json` — регистрация Debezium.
- `dbt/` — проект `de1`, профиль смотрит на ClickHouse.
- `config/` — конфиги Jupyter и Superset.
- `ИНСТРУКЦИИ/` — пошаговые команды для ручного запуска, CDC и Superset.

## Запуск

Нужен Docker. Секреты — в `.env` (образец: `.env.example`). JAR `aws-java-sdk-bundle-1.12.526.jar` уже лежит в `spark/jars/` (его нет в git из-за размера, ссылка в `ИНСТРУКЦИИ/запуск_пайплайнов.md`).

```powershell
copy .env.example .env   # если ещё нет .env
docker compose up -d --build
```

Перед первым прогоном продаж в ClickHouse должны существовать база и таблица, их compose не создаёт:

```sql
CREATE DATABASE IF NOT EXISTS sales;

CREATE TABLE IF NOT EXISTS sales.raw_sales (
    event_id String,
    event_time DateTime,
    product_id Int32,
    product_name String,
    category String,
    price Float64,
    quantity Int32,
    customer_id Int32,
    country String
) ENGINE = MergeTree
ORDER BY (event_time, event_id);
```

Топик `product_sales` Kafka создаёт сама (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`), как только продюсер отправит первое сообщение. Дальше достаточно включить DAG `sales_generator` в UI Airflow.

Ручные ветки (Postgres, Debezium, стрим без Airflow) — в `ИНСТРУКЦИИ/запуск_пайплайнов.md`. Superset после первого старта нужно инициализировать по `ИНСТРУКЦИИ/активация superset.txt`.

## Куда смотреть, если делать свой проект

- Источник событий: `scripts/sales_producer_batch.py` (или JDBC в `pg_to_s3.py`, или Debezium в `pg-connector.json`).
- Контракт сообщения: схема в `scripts/kafka_to_s3_batch.py` и колонки `INSERT` в `scripts/s3_to_clickhouse.py`.
- Расписание и порядок шагов: `dags/sales_generator.py` и `dags/sales_pipeline.py`.
- Куда писать сырьё: путь `s3a://bucket/...` в скриптах. Garage создаёт бакет `bucket` при старте (`--default-bucket`).
- Модели поверх сырых данных: `dbt/`. Сейчас это заглушка.
- Отчёт: Superset → ClickHouse, URI из инструкции: `clickhouse+http://default:@clickhouse:8123/default` (для продаж укажи базу `sales`).

Пароли в compose учебные и зашиты в скрипты. Для своего проекта их лучше вынести в переменные окружения.

В `spark` в compose указан `platform: linux/arm64`. На Windows x64 эту строку убирают, иначе образ собирается под другую архитектуру.
