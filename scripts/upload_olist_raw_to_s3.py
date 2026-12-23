"""Загрузка сырых CSV Olist из data/raw в Garage S3."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from olist_s3 import (
    DEFAULT_PREFIX,
    EXPECTED_CSV,
    PROJECT_ROOT,
    bucket_name,
    object_key,
    object_uri,
    s3_client,
)

RAW_DIR = PROJECT_ROOT / "data" / "raw"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prefix",
        default=DEFAULT_PREFIX,
        help=f"префикс ключей в бакете (по умолчанию {DEFAULT_PREFIX})",
    )
    return parser.parse_args()


def missing_local_files() -> list[str]:
    return [name for name in EXPECTED_CSV if not (RAW_DIR / name).is_file()]


def upload_file(client, bucket: str, prefix: str, path: Path) -> int:
    key = object_key(prefix, path.name)
    client.upload_file(
        str(path),
        bucket,
        key,
        ExtraArgs={"ContentType": "text/csv"},
    )
    remote_size = client.head_object(Bucket=bucket, Key=key)["ContentLength"]
    local_size = path.stat().st_size
    if remote_size != local_size:
        raise RuntimeError(
            f"размер не совпал: local={local_size} s3={remote_size} key={key}"
        )
    return remote_size


def main() -> int:
    args = parse_args()
    missing = missing_local_files()
    if missing:
        logger.error("Нет CSV в %s:", RAW_DIR)
        for name in missing:
            logger.error("MISSING  %s", name)
        logger.error("Сначала запустите: python scripts/download_olist_dataset_locally.py")
        return 1

    try:
        client = s3_client()
        bucket = bucket_name()
        client.head_bucket(Bucket=bucket)
    except KeyError as exc:
        logger.error("Не задана переменная окружения: %s", exc)
        return 1
    except (BotoCoreError, ClientError) as exc:
        logger.error("Нет доступа к S3 bucket=%s: %s", bucket_name(), exc)
        return 1

    logger.info(
        "Загружаю %s CSV → s3://%s/%s/",
        len(EXPECTED_CSV),
        bucket,
        args.prefix.strip("/"),
    )

    failed = 0
    for name in EXPECTED_CSV:
        path = RAW_DIR / name
        try:
            size = upload_file(client, bucket, args.prefix, path)
        except (BotoCoreError, ClientError, RuntimeError, OSError) as exc:
            failed += 1
            logger.error("FAIL %s | %s", name, exc)
            continue
        logger.info(
            "OK  %-42s %8.1f KB  → %s",
            name,
            size / 1024,
            object_uri(args.prefix, name),
        )

    if failed:
        logger.error("Ошибок загрузки в S3: %s/%s", failed, len(EXPECTED_CSV))
        return 1

    logger.info("Все таблицы в S3: s3://%s/%s/", bucket, args.prefix.strip("/"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
