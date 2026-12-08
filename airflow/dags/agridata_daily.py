"""DAG quotidien : attend Bronze, valide/nettoie en Silver, puis agrège Gold."""

import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor


SPARK_JOBS = Path("/workspace/spark/jobs")
BRONZE_LOG = Path("/data/delta/bronze/events/_delta_log")


def wait_for_bronze() -> bool:
    return BRONZE_LOG.is_dir() and any(BRONZE_LOG.iterdir())


def run_spark_job(job_name: str) -> None:
    job_path = SPARK_JOBS / f"{job_name}.py"
    environment = os.environ.copy()
    environment.update(
        {
            "SPARK_CONF_DIR": "/workspace/spark/conf",
            "SPARK_LOCAL_IP": "127.0.0.1",
            "PYSPARK_DRIVER_PYTHON": sys.executable,
        }
    )
    subprocess.run([sys.executable, str(job_path)], check=True, env=environment)


with DAG(
    dag_id="agridata_daily",
    description="Traite Bronze en Silver puis actualise les agrégats Gold",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "agridata", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["agridata", "lakehouse"],
) as dag:
    bronze_ready = PythonSensor(
        task_id="wait_for_bronze_data",
        python_callable=wait_for_bronze,
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
    )
    build_silver = PythonOperator(
        task_id="build_silver_and_validate",
        python_callable=run_spark_job,
        op_kwargs={"job_name": "silver"},
    )
    build_gold = PythonOperator(
        task_id="build_gold_daily_aggregates",
        python_callable=run_spark_job,
        op_kwargs={"job_name": "gold"},
    )

    bronze_ready >> build_silver >> build_gold
