"""DAG quotidien : attend Bronze, construit Silver (incrémental), contrôle la qualité, puis construit Gold.

Déclenchement manuel avec rejeu complet : paramètre `full_refresh` = true (efface Silver et son checkpoint
et recalcule depuis Bronze, par exemple après une modification d'une règle de nettoyage).
"""

import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

log = logging.getLogger(__name__)

SPARK_JOBS = Path("/workspace/spark/jobs")
BRONZE_LOG = Path("/data/delta/bronze/events/_delta_log")
QUALITY_SUMMARY = Path("/data/reports/quality/silver-summary.json")
MAX_REJECT_RATE = float(os.environ.get("AGRIDATA_MAX_REJECT_RATE", "0.10"))


def wait_for_bronze() -> bool:
    return BRONZE_LOG.is_dir() and any(BRONZE_LOG.iterdir())


def run_spark_job(job_name: str, extra_args: list[str] | None = None) -> None:
    command = [sys.executable, str(SPARK_JOBS / f"{job_name}.py"), *(extra_args or [])]
    environment = os.environ.copy()
    environment.update({
        "SPARK_CONF_DIR": "/workspace/spark/conf",
        "SPARK_LOCAL_IP": "127.0.0.1",
        "PYSPARK_PYTHON": sys.executable,
        "PYSPARK_DRIVER_PYTHON": sys.executable,
    })
    result = subprocess.run(command, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    # La sortie du processus Spark n'est pas capturée par Airflow : on la recopie dans le journal de la tâche.
    for line in result.stdout.splitlines()[-300:]:
        log.info(line)
    if result.returncode:
        raise RuntimeError(f"{job_name}.py a échoué (code {result.returncode}) ; voir le journal ci-dessus.")


def build_silver(**context) -> None:
    run_spark_job("silver", ["--full-refresh"] if context["params"].get("full_refresh") else [])


def build_gold() -> None:
    run_spark_job("gold")


def quality_gate() -> None:
    """Bloque Gold si la part de mesures rejetées dépasse le seuil (capteurs défaillants, schéma modifié...)."""
    summary = json.loads(QUALITY_SUMMARY.read_text(encoding="utf-8"))
    rate = summary["reject_rate"]
    log.info("Mesures lues : %s, rejetées : %s (%.2f %%)", summary["totals"].get("total", 0),
             summary["totals"].get("rejected", 0), rate * 100)
    if rate > MAX_REJECT_RATE:
        raise AirflowFailException(
            f"Taux de rejet {rate:.1%} supérieur au seuil {MAX_REJECT_RATE:.0%} : Gold n'est pas mis à jour.")


with DAG(
    dag_id="agridata_daily",
    description="Bronze -> Silver (incrémental) -> contrôle qualité -> Gold",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"full_refresh": Param(False, type="boolean", description="Rejouer Silver depuis le début de Bronze")},
    default_args={"owner": "agridata", "retries": 2, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(hours=1)},
    tags=["agridata", "lakehouse"],
) as dag:
    bronze_ready = PythonSensor(task_id="wait_for_bronze_data", python_callable=wait_for_bronze,
                                poke_interval=60, timeout=3600, mode="reschedule")
    silver = PythonOperator(task_id="build_silver_and_validate", python_callable=build_silver)
    gate = PythonOperator(task_id="quality_gate", python_callable=quality_gate, retries=0)
    gold = PythonOperator(task_id="build_gold_daily_aggregates", python_callable=build_gold)

    bronze_ready >> silver >> gate >> gold
