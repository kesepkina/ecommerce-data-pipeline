"""Скачивание датасета Olist Brazilian Ecommerce через Kaggle API и проверка таблиц."""

from __future__ import annotations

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
    print(f"Скачиваю {DATASET} → {OUTPUT_DIR}")
    download_path = download_dataset()
    print(f"Файлы датасета: {download_path}")

    search_root = OUTPUT_DIR if OUTPUT_DIR.exists() else download_path
    present, missing = verify_tables(search_root)

    print(f"\nНайдено таблиц: {len(present)}/{len(EXPECTED_TABLES)}")
    for name in present:
        size_kb = collect_csv_files(search_root)[name].stat().st_size / 1024
        print(f"  OK  {name} ({size_kb:.1f} KB)")

    if missing:
        print("\nОтсутствуют:")
        for name in missing:
            print(f"  MISSING  {name}")
        return 1

    print("\nВсе таблицы на месте.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
