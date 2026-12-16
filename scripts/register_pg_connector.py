"""Регистрация Debezium-коннектора: подставляет секреты из .env в pg-connector.json."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONNECTOR_PATH = PROJECT_ROOT / "pg-connector.json"
DEBEZIUM_URL = os.environ.get("DEBEZIUM_URL", "http://localhost:8083/connectors/")

load_dotenv(PROJECT_ROOT / ".env")


def main() -> int:
    required = ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
    missing = [name for name in required if name not in os.environ]
    if missing:
        print(f"Нет переменных в .env: {', '.join(missing)}", file=sys.stderr)
        return 1

    payload = json.loads(CONNECTOR_PATH.read_text(encoding="utf-8"))
    payload["config"]["database.user"] = os.environ["POSTGRES_USER"]
    payload["config"]["database.password"] = os.environ["POSTGRES_PASSWORD"]
    payload["config"]["database.dbname"] = os.environ["POSTGRES_DB"]

    request = urllib.request.Request(
        DEBEZIUM_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request) as response:
            print(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        print(exc.read().decode("utf-8"), file=sys.stderr)
        return 1
    except urllib.error.URLError as exc:
        print(f"Debezium недоступен: {exc}", file=sys.stderr)
        return 1

    print(f"Коннектор {payload['name']} зарегистрирован")
    return 0


if __name__ == "__main__":
    sys.exit(main())
