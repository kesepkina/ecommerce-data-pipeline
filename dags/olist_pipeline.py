from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

DBT_DIR = "/opt/airflow/dbt"
SCRIPTS_DIR = "/opt/airflow/scripts"
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="olist_pipeline",
    description="Kaggle -> raw -> dbt (stg, int, marts)",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["olist", "dbt"],
) as dag:

    download = BashOperator(
        task_id="download_kaggle",
        bash_command=f"python {SCRIPTS_DIR}/download_olist_dataset_locally.py",
    )

    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=(
            f"python {SCRIPTS_DIR}/load_olist_dataset_to_postgres.py --mode full_refresh"
        ),
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"dbt deps {DBT_ARGS}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"dbt build {DBT_ARGS}",
    )

    download >> load_raw >> dbt_deps >> dbt_build
