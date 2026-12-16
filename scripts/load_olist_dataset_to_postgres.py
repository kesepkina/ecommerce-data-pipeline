"""Загрузка CSV Olist Brazilian Ecommerce в PostgreSQL (схема raw).

Режимы:
  full_refresh — пересоздать таблицы и залить CSV целиком
  append       — добавить только новые строки (по primary key / natural key)
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2 import Error as PgError
from psycopg2 import OperationalError, sql

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

PG_CONFIG = {
    "host": os.environ["POSTGRES_HOST"],
    "port": int(os.environ["POSTGRES_PORT"]),
    "dbname": os.environ["POSTGRES_DB"],
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
}

SCHEMA = "raw"
MODES = ("full_refresh", "append")


@dataclass(frozen=True)
class TableSpec:
    table: str
    columns_ddl: str
    pk: tuple[str, ...]  # пустой → dedup по всем колонкам


TABLES: dict[str, TableSpec] = {
    "olist_customers_dataset.csv": TableSpec(
        "customers",
        """
        customer_id TEXT PRIMARY KEY,
        customer_unique_id TEXT NOT NULL,
        customer_zip_code_prefix TEXT,
        customer_city TEXT,
        customer_state TEXT
        """,
        ("customer_id",),
    ),
    "olist_geolocation_dataset.csv": TableSpec(
        "geolocation",
        """
        geolocation_zip_code_prefix TEXT,
        geolocation_lat DOUBLE PRECISION,
        geolocation_lng DOUBLE PRECISION,
        geolocation_city TEXT,
        geolocation_state TEXT
        """,
        (),
    ),
    "olist_orders_dataset.csv": TableSpec(
        "orders",
        """
        order_id TEXT PRIMARY KEY,
        customer_id TEXT,
        order_status TEXT,
        order_purchase_timestamp TIMESTAMP,
        order_approved_at TIMESTAMP,
        order_delivered_carrier_date TIMESTAMP,
        order_delivered_customer_date TIMESTAMP,
        order_estimated_delivery_date TIMESTAMP
        """,
        ("order_id",),
    ),
    "olist_order_items_dataset.csv": TableSpec(
        "order_items",
        """
        order_id TEXT,
        order_item_id INTEGER,
        product_id TEXT,
        seller_id TEXT,
        shipping_limit_date TIMESTAMP,
        price NUMERIC(10, 2),
        freight_value NUMERIC(10, 2),
        PRIMARY KEY (order_id, order_item_id)
        """,
        ("order_id", "order_item_id"),
    ),
    "olist_order_payments_dataset.csv": TableSpec(
        "order_payments",
        """
        order_id TEXT,
        payment_sequential INTEGER,
        payment_type TEXT,
        payment_installments INTEGER,
        payment_value NUMERIC(10, 2),
        PRIMARY KEY (order_id, payment_sequential)
        """,
        ("order_id", "payment_sequential"),
    ),
    "olist_order_reviews_dataset.csv": TableSpec(
        "order_reviews",
        """
        review_id TEXT,
        order_id TEXT,
        review_score INTEGER,
        review_comment_title TEXT,
        review_comment_message TEXT,
        review_creation_date TIMESTAMP,
        review_answer_timestamp TIMESTAMP,
        PRIMARY KEY (review_id, order_id)
        """,
        ("review_id", "order_id"),
    ),
    "olist_products_dataset.csv": TableSpec(
        "products",
        """
        product_id TEXT PRIMARY KEY,
        product_category_name TEXT,
        product_name_lenght INTEGER,
        product_description_lenght INTEGER,
        product_photos_qty INTEGER,
        product_weight_g NUMERIC,
        product_length_cm NUMERIC,
        product_height_cm NUMERIC,
        product_width_cm NUMERIC
        """,
        ("product_id",),
    ),
    "olist_sellers_dataset.csv": TableSpec(
        "sellers",
        """
        seller_id TEXT PRIMARY KEY,
        seller_zip_code_prefix TEXT,
        seller_city TEXT,
        seller_state TEXT
        """,
        ("seller_id",),
    ),
    "product_category_name_translation.csv": TableSpec(
        "product_category_name_translation",
        """
        product_category_name TEXT PRIMARY KEY,
        product_category_name_english TEXT
        """,
        ("product_category_name",),
    ),
}


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    conn.commit()


def recreate_table(conn, spec: TableSpec) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
            )
        )
        cur.execute(
            sql.SQL("CREATE TABLE {}.{} ({})").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
                sql.SQL(spec.columns_ddl),
            )
        )


def ensure_table(conn, spec: TableSpec) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({})").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
                sql.SQL(spec.columns_ddl),
            )
        )


def table_count(conn, table: str) -> int:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(table),
            )
        )
        return cur.fetchone()[0]


def copy_into(conn, schema: str, table: str, csv_path: Path) -> None:
    with csv_path.open("r", encoding="utf-8", newline="") as f, conn.cursor() as cur:
        cur.copy_expert(
            sql.SQL(
                "COPY {}.{} FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')"
            )
            .format(sql.Identifier(schema), sql.Identifier(table))
            .as_string(conn),
            f,
        )


def _insert_new_from_staging(conn, spec: TableSpec, staging: str) -> None:
    target = sql.SQL("{}.{}").format(sql.Identifier(SCHEMA), sql.Identifier(spec.table))
    stage = sql.Identifier(staging)

    with conn.cursor() as cur:
        if spec.pk:
            cur.execute(
                sql.SQL("INSERT INTO {} SELECT * FROM {} ON CONFLICT DO NOTHING").format(
                    target, stage
                )
            )
            return

        # Нет PK (geolocation): EXCEPT быстрее коррелированного NOT EXISTS
        cur.execute(
            sql.SQL("INSERT INTO {} SELECT * FROM {} EXCEPT SELECT * FROM {}").format(
                target, stage, target
            )
        )


def load_full_refresh(conn, spec: TableSpec, csv_path: Path) -> int:
    try:
        recreate_table(conn, spec)
        copy_into(conn, SCHEMA, spec.table, csv_path)
        rows = table_count(conn, spec.table)
        conn.commit()
        return rows
    except PgError:
        conn.rollback()
        raise


def load_append(conn, spec: TableSpec, csv_path: Path) -> int:
    try:
        ensure_table(conn, spec)
        staging = f"_stg_{spec.table}"
        before = table_count(conn, spec.table)

        with conn.cursor() as cur:
            cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(staging)))
            cur.execute(
                sql.SQL("CREATE TEMP TABLE {} (LIKE {}.{} INCLUDING DEFAULTS)").format(
                    sql.Identifier(staging),
                    sql.Identifier(SCHEMA),
                    sql.Identifier(spec.table),
                )
            )
        copy_into(conn, "pg_temp", staging, csv_path)
        _insert_new_from_staging(conn, spec, staging)
        inserted = table_count(conn, spec.table) - before
        conn.commit()
        return inserted
    except PgError:
        conn.rollback()
        raise


def format_pg_error(exc: PgError) -> str:
    message = (exc.pgerror or str(exc)).strip()
    if exc.pgcode:
        return f"{message} (SQLSTATE {exc.pgcode})"
    return message


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=MODES,
        default="full_refresh",
        help="full_refresh (по умолчанию) или append",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    missing = [name for name in TABLES if not (RAW_DIR / name).exists()]
    if missing:
        logger.error("Нет CSV в %s:", RAW_DIR)
        for name in missing:
            logger.error("MISSING  %s", name)
        logger.error("Сначала запустите: python scripts/download_olist_dataset_locally.py")
        return 1

    loader = load_full_refresh if args.mode == "full_refresh" else load_append
    logger.info(
        "Режим: %s | %s:%s/%s",
        args.mode,
        PG_CONFIG["host"],
        PG_CONFIG["port"],
        PG_CONFIG["dbname"],
    )

    try:
        conn = psycopg2.connect(**PG_CONFIG)
    except OperationalError as exc:
        logger.error("Ошибка подключения к PostgreSQL: %s", format_pg_error(exc))
        return 1

    with closing(conn):
        try:
            ensure_schema(conn)
        except PgError as exc:
            conn.rollback()
            logger.error("Ошибка создания схемы %s: %s", SCHEMA, format_pg_error(exc))
            return 1

        logger.info("Схема %s готова", SCHEMA)
        failed = 0

        for csv_name, spec in TABLES.items():
            try:
                rows = loader(conn, spec, RAW_DIR / csv_name)
            except PgError as exc:
                failed += 1
                logger.error(
                    "FAIL %s.%s ← %s | %s",
                    SCHEMA,
                    spec.table,
                    csv_name,
                    format_pg_error(exc),
                )
                continue

            label = "строк" if args.mode == "full_refresh" else "новых"
            logger.info(
                "OK  %s.%-36s %8s %s  ← %s",
                SCHEMA,
                spec.table,
                rows,
                label,
                csv_name,
            )

        if failed:
            logger.error("Ошибок: %s/%s", failed, len(TABLES))
            return 1

        logger.info("Обработано таблиц: %s", len(TABLES))
        return 0


if __name__ == "__main__":
    sys.exit(main())
