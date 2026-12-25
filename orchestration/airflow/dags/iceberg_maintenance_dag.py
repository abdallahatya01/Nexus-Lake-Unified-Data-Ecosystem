import json
import logging
import os
import socket
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator


LOGGER = logging.getLogger(__name__)


def _emit_metric(name, value, metric_type, tags):
    host = os.getenv("AIRFLOW__METRICS__STATSD_HOST", "statsd-exporter")
    try:
        port = int(os.getenv("AIRFLOW__METRICS__STATSD_PORT", "8125"))
        encoded_tags = ",".join(f"{key}:{value}" for key, value in tags.items())
        metric = f"{name}:{value}|{metric_type}|#{encoded_tags}".encode("utf-8")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.sendto(metric, (host, port))
    except (OSError, ValueError):
        LOGGER.warning("Could not send Airflow maintenance metric %s", name, exc_info=True)


def _record_task_metric(context, result):
    task_instance = context["ti"]
    parts = task_instance.task_id.split("_", 2)
    layer = parts[1] if len(parts) > 1 else "unknown"
    table = parts[2] if len(parts) > 2 else "unknown"
    tags = {"layer": layer, "table": table, "result": result}
    _emit_metric("iceberg_maintenance_airflow_tasks", 1, "c", tags)
    duration = task_instance.duration
    if duration is not None:
        _emit_metric(
            "iceberg_maintenance_airflow_task_duration_seconds",
            int(duration * 1000),
            "ms",
            tags,
        )


def _record_success(context):
    _record_task_metric(context, "success")


def _record_failure(context):
    _record_task_metric(context, "failure")


DEFAULT_ARGS = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

ICEBERG_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4"
)
POLICY_FILE = Path("/opt/project/lakehouse/iceberg/maintenance_policies.json")
if not POLICY_FILE.exists():
    POLICY_FILE = (
        Path(__file__).resolve().parents[3]
        / "lakehouse"
        / "iceberg"
        / "maintenance_policies.json"
    )
with POLICY_FILE.open(encoding="utf-8") as policy_file:
    POLICIES = json.load(policy_file)


def _maintenance_task(layer, table_name):
    return BashOperator(
        task_id=f"maintain_{layer}_{table_name}",
        bash_command=(
            "docker exec lakehouse-platform-spark-1 "
            "/opt/spark/bin/spark-submit --master 'local[*]' "
            "--driver-memory 768m "
            f"--packages {ICEBERG_PACKAGES} "
            "/opt/project/lakehouse/iceberg/maintenance.py "
            f"--layer {layer} --table {table_name}"
        ),
        max_active_tis_per_dag=1,
        on_success_callback=_record_success,
        on_failure_callback=_record_failure,
    )


with DAG(
    dag_id="iceberg_table_maintenance",
    description=(
        "Compact Iceberg files, expire retained snapshots, remove old orphan files, "
        "and optimize manifests across Bronze, Silver, and Gold."
    ),
    start_date=datetime(2024, 1, 1),
    schedule="15 3 * * *",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "iceberg", "maintenance"],
) as dag:
    for layer, policy in POLICIES.items():
        for table_name in policy["tables"]:
            _maintenance_task(layer, table_name)
