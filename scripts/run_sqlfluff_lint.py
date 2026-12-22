from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "dbt"


def to_dbt_path(path_str: str) -> str:
    path = Path(path_str)
    try:
        return str(path.resolve().relative_to(DBT_DIR))
    except ValueError:
        parts = path.parts
        if parts and parts[0] == "dbt":
            return str(Path(*parts[1:]))
        return path_str


def main() -> int:
    files = [to_dbt_path(arg) for arg in sys.argv[1:]]
    return subprocess.call(["sqlfluff", "lint", *files], cwd=DBT_DIR)


if __name__ == "__main__":
    raise SystemExit(main())
