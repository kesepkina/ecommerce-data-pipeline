"""Проверка схемы raw после загрузки Olist: таблицы на месте, непустые, с batch_id."""

from __future__ import annotations

import logging
import os
import sys

import psycopg2
from psycopg2 import sql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

SCHEMA = "raw"
TABLES = (
    "customers",
    "geolocation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "product_category_name_translation",
)


def pg_config() -> dict[str, str | int]:
    return {
        "host": os.environ["POSTGRES_HOST"],
        "port": int(os.environ["POSTGRES_PORT"]),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def main() -> int:
    failed = 0
    with psycopg2.connect(**pg_config()) as conn, conn.cursor() as cur:
        for table in TABLES:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = %s
                )
                """,
                (SCHEMA, table),
            )
            if not cur.fetchone()[0]:
                logger.error("MISSING  %s.%s", SCHEMA, table)
                failed += 1
                continue

            cur.execute(
                sql.SQL(
                    """
                    SELECT
                        COUNT(*) AS row_count,
                        COUNT(*) FILTER (WHERE batch_id IS NULL) AS null_batch
                    FROM {}.{}
                    """
                ).format(sql.Identifier(SCHEMA), sql.Identifier(table))
            )
            row_count, null_batch = cur.fetchone()
            if row_count < 1:
                logger.error("EMPTY  %s.%s", SCHEMA, table)
                failed += 1
                continue
            if null_batch:
                logger.error(
                    "NULL batch_id  %s.%s  rows=%s nulls=%s",
                    SCHEMA,
                    table,
                    row_count,
                    null_batch,
                )
                failed += 1
                continue

            logger.info("OK  %s.%-36s %8s rows", SCHEMA, table, row_count)

    if failed:
        logger.error("Ошибок проверки raw: %s/%s", failed, len(TABLES))
        return 1

    logger.info("Схема %s готова: %s таблиц", SCHEMA, len(TABLES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
