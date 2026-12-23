"""Olist ELT: Kaggle CSV → S3 → Postgres raw → dbt (stg, int, marts)."""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup

DBT_DIR = "/opt/airflow/dbt"
SCRIPTS_DIR = "/opt/airflow/scripts"
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

DOC_MD = """
### Olist pipeline

Ежедневный ELT статичного датасета Olist Brazilian Ecommerce.

1. **ingest** — скачать CSV с Kaggle, положить в Garage S3, загрузить в `raw`, проверить 9 таблиц.
2. **dbt** — source-тесты, затем слои `staging` → `intermediate` → `marts`.

Режим загрузки задаётся параметром `load_mode`:
- `append` (по умолчанию) — добавляет только новые ключи, dbt-views не трогает;
- `full_refresh` — пересоздаёт таблицы `raw` (`DROP ... CASCADE`). После него dbt заново соберёт views.

Если упала загрузка в S3 — смотреть `data/raw` и логи `upload_raw_s3`.
Если упала загрузка raw — смотреть префикс `olist/raw/<ds>` в бакете и логи `load_raw`.
Если упала проверка raw — логи `check_raw`.
Если упал dbt — смотреть `logs/dbt` и схему `dbt_test_failures`.
"""


def dbt_build(select: str) -> str:
    return (
        f"dbt build {DBT_ARGS} --select {select} "
        "--indirect-selection buildable"
    )


default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="olist_pipeline",
    description="Kaggle -> S3 -> raw -> dbt (stg, int, marts)",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["olist", "dbt", "postgres", "s3"],
    params={
        "load_mode": Param(
            "append",
            enum=["append", "full_refresh"],
            description="append — только новые ключи; full_refresh — пересоздать raw",
        ),
    },
    doc_md=DOC_MD,
) as dag:

    with TaskGroup(group_id="ingest") as ingest:
        download = BashOperator(
            task_id="download_kaggle",
            bash_command=f"python {SCRIPTS_DIR}/download_olist_dataset_locally.py",
            execution_timeout=timedelta(minutes=30),
        )

        upload_s3 = BashOperator(
            task_id="upload_raw_s3",
            bash_command=(
                f"python {SCRIPTS_DIR}/upload_olist_raw_to_s3.py "
                "--prefix olist/raw/{{ ds }}"
            ),
            execution_timeout=timedelta(minutes=10),
        )

        load_raw = BashOperator(
            task_id="load_raw",
            bash_command=(
                f"python {SCRIPTS_DIR}/load_olist_dataset_to_postgres.py "
                "--mode {{ params.load_mode }} "
                "--source s3 "
                "--prefix olist/raw/{{ ds }}"
            ),
            execution_timeout=timedelta(minutes=20),
        )

        check_raw = BashOperator(
            task_id="check_raw",
            bash_command=f"python {SCRIPTS_DIR}/check_olist_raw.py",
            execution_timeout=timedelta(minutes=5),
            retries=1,
        )

        download >> upload_s3 >> load_raw >> check_raw

    with TaskGroup(group_id="dbt") as dbt:
        ensure_deps = BashOperator(
            task_id="ensure_deps",
            bash_command=(
                f"test -f {DBT_DIR}/dbt_packages/dbt_utils/dbt_project.yml "
                f"|| dbt deps {DBT_ARGS}"
            ),
            execution_timeout=timedelta(minutes=10),
        )

        source_tests = BashOperator(
            task_id="source_tests",
            bash_command=f"dbt test {DBT_ARGS} --select source:olist",
            execution_timeout=timedelta(minutes=15),
        )

        staging = BashOperator(
            task_id="staging",
            bash_command=dbt_build("tag:staging"),
            execution_timeout=timedelta(minutes=20),
        )

        intermediate = BashOperator(
            task_id="intermediate",
            bash_command=dbt_build("tag:intermediate"),
            execution_timeout=timedelta(minutes=20),
        )

        marts = BashOperator(
            task_id="marts",
            bash_command=dbt_build("tag:marts"),
            execution_timeout=timedelta(minutes=20),
        )

        ensure_deps >> source_tests >> staging >> intermediate >> marts

    ingest >> dbt
