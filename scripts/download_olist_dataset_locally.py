"""Скачивание датасета Olist Brazilian Ecommerce через Kaggle API и проверка таблиц."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import kagglehub

DATASET = "olistbr/brazilian-ecommerce"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"

EXPECTED_TABLES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def download_dataset() -> Path:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = kagglehub.dataset_download(DATASET, output_dir=str(OUTPUT_DIR))
    return Path(path)


def collect_csv_files(root: Path) -> dict[str, Path]:
    return {p.name: p for p in root.rglob("*.csv")}


def verify_tables(root: Path) -> tuple[list[str], list[str]]:
    found = collect_csv_files(root)
    present = [name for name in EXPECTED_TABLES if name in found]
    missing = [name for name in EXPECTED_TABLES if name not in found]
    return present, missing


def main() -> int:
    logger.info("Скачиваю %s → %s", DATASET, OUTPUT_DIR)
    download_path = download_dataset()
    logger.info("Файлы датасета: %s", download_path)

    present, missing = verify_tables(download_path)

    logger.info("Найдено таблиц: %s/%s", len(present), len(EXPECTED_TABLES))
    found = collect_csv_files(download_path)

    for name in present:
        size_kb = found[name].stat().st_size / 1024
        logger.info("OK  %s (%.1f KB)", name, size_kb)

    if missing:
        logger.error("Отсутствуют:")
        for name in missing:
            logger.error("MISSING  %s", name)
        return 1

    logger.info("Все таблицы на месте.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
