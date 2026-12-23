"""Загрузка CSV Olist Brazilian Ecommerce в PostgreSQL (схема raw).

Режимы:
  full_refresh — пересоздать таблицы и залить CSV целиком
  append       — добавить только новые строки (по primary key / natural key)

Источник:
  s3    — CSV из Garage S3 (префикс olist/raw), по умолчанию
  local — CSV из data/raw
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import tempfile
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from psycopg2 import Error as PgError
from psycopg2 import OperationalError, sql

from olist_s3 import DEFAULT_PREFIX, bucket_name, download_csv_files

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SOURCES = ("local", "s3")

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
METADATA_COLUMNS = (
    ("ingested_at", "TIMESTAMPTZ"),
    ("source_file", "TEXT"),
    ("batch_id", "UUID"),
)
_METADATA_DDL = """,
        ingested_at TIMESTAMPTZ NOT NULL,
        source_file TEXT NOT NULL,
        batch_id UUID NOT NULL"""


@dataclass(frozen=True)
class TableSpec:
    table: str
    columns_ddl: str
    pk: tuple[str, ...]  # пустой → dedup по бизнес-колонкам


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


def business_column_names(columns_ddl: str) -> tuple[str, ...]:
    names: list[str] = []
    for line in columns_ddl.splitlines():
        line = line.strip().rstrip(",")
        if not line or line.upper().startswith("PRIMARY KEY"):
            continue
        names.append(line.split()[0])
    return tuple(names)


def _columns_ddl(spec: TableSpec) -> sql.SQL:
    return sql.SQL(spec.columns_ddl.strip().rstrip(",") + _METADATA_DDL)


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    conn.commit()


def recreate_table(conn, spec: TableSpec) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
            )
        )
        cur.execute(
            sql.SQL("CREATE TABLE {}.{} ({})").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
                _columns_ddl(spec),
            )
        )


def ensure_metadata_columns(conn, spec: TableSpec) -> None:
    """Старые таблицы без метаданных: колонки nullable, чтобы ALTER прошёл на непустой таблице."""
    with conn.cursor() as cur:
        for name, col_type in METADATA_COLUMNS:
            cur.execute(
                sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} {}").format(
                    sql.Identifier(SCHEMA),
                    sql.Identifier(spec.table),
                    sql.Identifier(name),
                    sql.SQL(col_type),
                )
            )


def ensure_table(conn, spec: TableSpec) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({})").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
                _columns_ddl(spec),
            )
        )
    ensure_metadata_columns(conn, spec)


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


def create_staging(conn, spec: TableSpec) -> str:
    """Временная таблица только с бизнес-колонками, в порядке CSV."""
    staging = f"_stg_{spec.table}"
    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(staging)))
        cur.execute(
            sql.SQL("CREATE TEMP TABLE {} (LIKE {}.{} INCLUDING DEFAULTS)").format(
                sql.Identifier(staging),
                sql.Identifier(SCHEMA),
                sql.Identifier(spec.table),
            )
        )
        for name, _col_type in METADATA_COLUMNS:
            cur.execute(
                sql.SQL("ALTER TABLE {} DROP COLUMN {}").format(
                    sql.Identifier(staging),
                    sql.Identifier(name),
                )
            )
    return staging


def _insert_from_staging(
    conn,
    spec: TableSpec,
    staging: str,
    *,
    source_file: str,
    batch_id: uuid.UUID,
    ingested_at: datetime,
    only_new: bool,
) -> None:
    business = business_column_names(spec.columns_ddl)
    biz_cols = sql.SQL(", ").join(sql.Identifier(name) for name in business)
    insert_cols = sql.SQL(", ").join(
        sql.Identifier(name) for name in (*business, *(name for name, _ in METADATA_COLUMNS))
    )
    target = sql.SQL("{}.{}").format(sql.Identifier(SCHEMA), sql.Identifier(spec.table))
    stage = sql.Identifier(staging)
    params = (ingested_at, source_file, batch_id)

    with conn.cursor() as cur:
        if not only_new or spec.pk:
            query = sql.SQL("INSERT INTO {} ({}) SELECT {}, %s, %s, %s FROM {}").format(
                target, insert_cols, biz_cols, stage
            )
            if only_new and spec.pk:
                query = sql.SQL("{} ON CONFLICT DO NOTHING").format(query)
            cur.execute(query, params)
            return

        # Нет PK (geolocation): EXCEPT только по бизнес-колонкам, иначе metadata
        # делает каждую повторную загрузку «новой».
        cur.execute(
            sql.SQL(
                "INSERT INTO {} ({}) "
                "SELECT {}, %s, %s, %s FROM ("
                "SELECT {} FROM {} EXCEPT SELECT {} FROM {}"
                ") AS new_rows"
            ).format(target, insert_cols, biz_cols, biz_cols, stage, biz_cols, target),
            params,
        )


def load_full_refresh(
    conn,
    spec: TableSpec,
    csv_path: Path,
    batch_id: uuid.UUID,
    ingested_at: datetime,
) -> int:
    try:
        recreate_table(conn, spec)
        staging = create_staging(conn, spec)
        copy_into(conn, "pg_temp", staging, csv_path)
        _insert_from_staging(
            conn,
            spec,
            staging,
            source_file=csv_path.name,
            batch_id=batch_id,
            ingested_at=ingested_at,
            only_new=False,
        )
        rows = table_count(conn, spec.table)
        conn.commit()
        return rows
    except PgError:
        conn.rollback()
        raise


def load_append(
    conn,
    spec: TableSpec,
    csv_path: Path,
    batch_id: uuid.UUID,
    ingested_at: datetime,
) -> int:
    try:
        ensure_table(conn, spec)
        before = table_count(conn, spec.table)
        staging = create_staging(conn, spec)
        copy_into(conn, "pg_temp", staging, csv_path)
        _insert_from_staging(
            conn,
            spec,
            staging,
            source_file=csv_path.name,
            batch_id=batch_id,
            ingested_at=ingested_at,
            only_new=True,
        )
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
        default="append",
        help="append (по умолчанию) или full_refresh",
    )
    parser.add_argument(
        "--source",
        choices=SOURCES,
        default="s3",
        help="s3 (по умолчанию) или local",
    )
    parser.add_argument(
        "--prefix",
        default=DEFAULT_PREFIX,
        help=f"префикс CSV в S3 (по умолчанию {DEFAULT_PREFIX})",
    )
    return parser.parse_args()


def missing_csv(raw_dir: Path) -> list[str]:
    return [name for name in TABLES if not (raw_dir / name).is_file()]


def resolve_raw_dir(args: argparse.Namespace, tmp_dir: Path | None) -> Path | None:
    if args.source == "local":
        missing = missing_csv(RAW_DIR)
        if missing:
            logger.error("Нет CSV в %s:", RAW_DIR)
            for name in missing:
                logger.error("MISSING  %s", name)
            logger.error("Сначала запустите: python scripts/download_olist_dataset_locally.py")
            return None
        return RAW_DIR

    if tmp_dir is None:
        raise RuntimeError("для --source s3 нужен временный каталог")

    try:
        download_csv_files(tmp_dir, args.prefix)
    except KeyError as exc:
        logger.error("Не задана переменная окружения: %s", exc)
        return None
    except (BotoCoreError, ClientError, OSError) as exc:
        logger.error(
            "Не удалось скачать CSV из s3://%s/%s/: %s",
            bucket_name(),
            args.prefix.strip("/"),
            exc,
        )
        return None

    missing = missing_csv(tmp_dir)
    if missing:
        logger.error("Нет CSV в s3://%s/%s/:", bucket_name(), args.prefix.strip("/"))
        for name in missing:
            logger.error("MISSING  %s", name)
        logger.error("Сначала запустите: python scripts/upload_olist_raw_to_s3.py")
        return None
    return tmp_dir


def load_from_dir(args: argparse.Namespace, raw_dir: Path) -> int:
    loader = load_full_refresh if args.mode == "full_refresh" else load_append
    psycopg2.extras.register_uuid()
    batch_id = uuid.uuid4()
    ingested_at = datetime.now(timezone.utc)
    source_label = (
        f"s3://{bucket_name()}/{args.prefix.strip('/')}"
        if args.source == "s3"
        else str(RAW_DIR)
    )
    logger.info(
        "Режим: %s | source=%s | batch_id=%s | ingested_at=%s | %s:%s/%s",
        args.mode,
        source_label,
        batch_id,
        ingested_at.isoformat(),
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
                rows = loader(conn, spec, raw_dir / csv_name, batch_id, ingested_at)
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


def main() -> int:
    args = parse_args()
    if args.source == "s3":
        with tempfile.TemporaryDirectory(prefix="olist_raw_") as tmp:
            raw_dir = resolve_raw_dir(args, Path(tmp))
            if raw_dir is None:
                return 1
            return load_from_dir(args, raw_dir)

    raw_dir = resolve_raw_dir(args, None)
    if raw_dir is None:
        return 1
    return load_from_dir(args, raw_dir)


if __name__ == "__main__":
    sys.exit(main())
