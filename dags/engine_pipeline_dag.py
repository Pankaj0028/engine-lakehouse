"""Daily orchestration of the engine sensor lakehouse pipeline."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

SRC = "/opt/airflow/src"
LANDING = Path("/opt/airflow/data/landing")
BATCH = "--batch-date {{ ds }}"


def landing_has_files() -> bool:
    return any(LANDING.glob("*.txt"))


default_args = {"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="engine_sensor_lakehouse",
    description="Ingest -> validate -> transform -> DQ -> load (NASA C-MAPSS engine sensors)",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "pyspark", "engine-sensors"],
) as dag:
    prepare = BashOperator(
        task_id="prepare_sample_data_if_missing",
        bash_command=f"if [ \"${{GENERATE_SAMPLE_DATA:-true}}\" = \"true\" ]; then python {SRC}/generate_sample_data.py --if-missing; fi",
    )
    check = ShortCircuitOperator(task_id="check_landing_zone", python_callable=landing_has_files)
    ingest = BashOperator(task_id="ingest_raw", bash_command=f"python {SRC}/ingest.py {BATCH}")
    validate = BashOperator(task_id="validate_to_clean", bash_command=f"python {SRC}/validate.py {BATCH}")
    transform = BashOperator(task_id="transform_to_curated", bash_command=f"python {SRC}/transform.py {BATCH}")
    quality = BashOperator(task_id="data_quality_checks", bash_command=f"python {SRC}/quality_checks.py {BATCH}")
    load = BashOperator(task_id="load_postgres_star_schema", bash_command=f"python {SRC}/load_warehouse.py {BATCH}")
    docs = BashOperator(task_id="publish_metadata_docs", bash_command=f"python {SRC}/lineage.py",
                        trigger_rule="all_done")

    prepare >> check >> ingest >> validate >> transform >> quality >> load >> docs
