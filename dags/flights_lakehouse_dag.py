"""Monthly lakehouse load: landing -> bronze -> silver -> dbt (gold) -> dbt tests.

One DAG run per month of 2013. catchup=True means turning the DAG on backfills every
month in order; any single month can be re-run from the UI and only that month's
partitions and fact rows are replaced, because every stage is idempotent.
"""
from datetime import datetime, timedelta

import os

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

PROJECT = os.environ.get("PROJECT_DIR", "/opt/project")
DBT = f"cd {PROJECT}/dbt && dbt --no-use-colors"
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def _run_stage(stage: str, month: str, **_):
    import sys

    sys.path.insert(0, PROJECT)
    from pipeline import bronze, extract, silver
    from pipeline.spark import get_spark

    if stage == "extract":
        print(extract.extract_month(month), "rows landed")
        return
    spark = get_spark(f"{stage}-{month}")
    try:
        if stage == "bronze":
            print(bronze.bronze_month(spark, month), "rows in bronze")
        else:
            stats = silver.silver_month(spark, month)
            print(stats)
            if stats["clean"] == 0:
                raise ValueError(f"silver produced no rows for {month}")
    finally:
        spark.stop()


with DAG(
    dag_id="flights_lakehouse_monthly",
    description="NYC flights 2013: monthly ELT into a DuckDB star schema",
    start_date=datetime(2013, 1, 1),
    end_date=datetime(2013, 12, 31),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,  # months share the warehouse file, so load them one at a time
    default_args=default_args,
    tags=["lakehouse", "dbt", "spark"],
) as dag:
    reference = BashOperator(
        task_id="load_reference_tables",
        bash_command=(
            f"cd {PROJECT} && python -m pipeline.extract --reference && "
            f"python -m pipeline.bronze --reference && python -m pipeline.silver --reference"
        ),
    )
    extract = PythonOperator(task_id="extract_to_landing", python_callable=_run_stage,
                             op_kwargs={"stage": "extract", "month": MONTH})
    to_bronze = PythonOperator(task_id="landing_to_bronze", python_callable=_run_stage,
                               op_kwargs={"stage": "bronze", "month": MONTH})
    to_silver = PythonOperator(task_id="bronze_to_silver", python_callable=_run_stage,
                               op_kwargs={"stage": "silver", "month": MONTH})
    dbt_run = BashOperator(
        task_id="dbt_build_gold",
        bash_command=f"{DBT} run --profiles-dir . --vars '{{load_month: \"{MONTH}\"}}'",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{DBT} test --profiles-dir .",
    )

    reference >> extract >> to_bronze >> to_silver >> dbt_run >> dbt_test
