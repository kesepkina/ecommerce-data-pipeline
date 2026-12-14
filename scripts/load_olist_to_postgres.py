"""Загрузка CSV Olist Brazilian Ecommerce в PostgreSQL (схема raw)."""

from __future__ import annotations

import os
import sys
from contextlib import closing
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

load_dotenv(PROJECT_ROOT / ".env")

PG_CONFIG = {
    "host": os.environ["POSTGRES_HOST"],
    "port": int(os.environ["POSTGRES_PORT"]),
    "dbname": os.environ["POSTGRES_DB"],
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
}

SCHEMA = "raw"

# csv_filename → (table_name, CREATE TABLE DDL без имени схемы)
TABLES: dict[str, tuple[str, str]] = {
    "olist_customers_dataset.csv": (
        "customers",
        """
        customer_id TEXT PRIMARY KEY,
        customer_unique_id TEXT NOT NULL,
        customer_zip_code_prefix TEXT,
        customer_city TEXT,
        customer_state TEXT
        """,
    ),
    "olist_geolocation_dataset.csv": (
        "geolocation",
        """
        geolocation_zip_code_prefix TEXT,
        geolocation_lat DOUBLE PRECISION,
        geolocation_lng DOUBLE PRECISION,
        geolocation_city TEXT,
        geolocation_state TEXT
        """,
    ),
    "olist_orders_dataset.csv": (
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
    ),
    "olist_order_items_dataset.csv": (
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
    ),
    "olist_order_payments_dataset.csv": (
        "order_payments",
        """
        order_id TEXT,
        payment_sequential INTEGER,
        payment_type TEXT,
        payment_installments INTEGER,
        payment_value NUMERIC(10, 2),
        PRIMARY KEY (order_id, payment_sequential)
        """,
    ),
    "olist_order_reviews_dataset.csv": (
        "order_reviews",
        """
        review_id TEXT,
        order_id TEXT,
        review_score INTEGER,
        review_comment_title TEXT,
        review_comment_message TEXT,
        review_creation_date TIMESTAMP,
        review_answer_timestamp TIMESTAMP
        """,
    ),
    "olist_products_dataset.csv": (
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
    ),
    "olist_sellers_dataset.csv": (
        "sellers",
        """
        seller_id TEXT PRIMARY KEY,
        seller_zip_code_prefix TEXT,
        seller_city TEXT,
        seller_state TEXT
        """,
    ),
    "product_category_name_translation.csv": (
        "product_category_name_translation",
        """
        product_category_name TEXT PRIMARY KEY,
        product_category_name_english TEXT
        """,
    ),
}


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    conn.commit()


def recreate_table(conn, table: str, columns_ddl: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(table),
            )
        )
        cur.execute(
            sql.SQL("CREATE TABLE {}.{} ({})").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(table),
                sql.SQL(columns_ddl),
            )
        )
    conn.commit()


def copy_csv(conn, table: str, csv_path: Path) -> int:
    with csv_path.open("r", encoding="utf-8", newline="") as f, conn.cursor() as cur:
        cur.copy_expert(
            sql.SQL(
                "COPY {}.{} FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')"
            ).format(sql.Identifier(SCHEMA), sql.Identifier(table)).as_string(conn),
            f,
        )
        cur.execute(
            sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(table),
            )
        )
        count = cur.fetchone()[0]
    conn.commit()
    return count


def main() -> int:
    missing = [name for name in TABLES if not (RAW_DIR / name).exists()]
    if missing:
        print(f"Нет CSV в {RAW_DIR}:")
        for name in missing:
            print(f"  MISSING  {name}")
        print("Сначала запустите: python scripts/dataset_download_script.py")
        return 1

    print(f"Подключение к {PG_CONFIG['host']}:{PG_CONFIG['port']}/{PG_CONFIG['dbname']}")
    with closing(psycopg2.connect(**PG_CONFIG)) as conn:
        ensure_schema(conn)
        print(f"Схема {SCHEMA} готова\n")

        for csv_name, (table, columns_ddl) in TABLES.items():
            csv_path = RAW_DIR / csv_name
            recreate_table(conn, table, columns_ddl)
            rows = copy_csv(conn, table, csv_path)
            print(f"  OK  {SCHEMA}.{table:<36} {rows:>8} строк  ← {csv_name}")

        print(f"\nЗагружено таблиц: {len(TABLES)}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
