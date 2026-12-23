"""Клиент Garage S3 для сырых CSV Olist."""

from __future__ import annotations

import os
from pathlib import Path

import boto3
from botocore.client import BaseClient, Config
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

EXPECTED_CSV = (
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
)

DEFAULT_PREFIX = "olist/raw"


def bucket_name() -> str:
    return (
        os.environ.get("S3_BUCKET")
        or os.environ.get("GARAGE_DEFAULT_BUCKET")
        or "bucket"
    )


def s3_client() -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://garage:3900"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.environ.get("S3_REGION", "garage"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def object_key(prefix: str, filename: str) -> str:
    return f"{prefix.strip('/')}/{filename}"


def object_uri(prefix: str, filename: str) -> str:
    return f"s3://{bucket_name()}/{object_key(prefix, filename)}"


def download_csv_files(dest: Path, prefix: str) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    client = s3_client()
    bucket = bucket_name()
    for name in EXPECTED_CSV:
        client.download_file(bucket, object_key(prefix, name), str(dest / name))
