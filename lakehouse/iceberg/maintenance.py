"""Run conservative Iceberg table maintenance through Spark SQL procedures."""
from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Callable
from urllib.parse import urlsplit
from urllib.request import urlopen

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg")
_nessie_uri = urlsplit(ICEBERG_REST_URI)
NESSIE_API_URI = os.getenv(
    "NESSIE_API_URI", f"{_nessie_uri.scheme}://{_nessie_uri.netloc}"
)


@dataclass(frozen=True)
class LayerPolicy:
    tables: tuple[str, ...]
    target_file_size_bytes: int
    min_input_files: int
    snapshot_retention_days: int
    orphan_retention_days: int
    retain_last_snapshots: int


with Path(__file__).with_name("maintenance_policies.json").open(encoding="utf-8") as _file:
    POLICIES = {
        layer: LayerPolicy(
            tables=tuple(values["tables"]),
            target_file_size_bytes=values["target_file_size_bytes"],
            min_input_files=values["min_input_files"],
            snapshot_retention_days=values["snapshot_retention_days"],
            orphan_retention_days=values["orphan_retention_days"],
            retain_last_snapshots=values["retain_last_snapshots"],
        )
        for layer, values in json.load(_file).items()
    }

OPERATIONS = ("compact", "expire_snapshots", "remove_orphan_files", "rewrite_manifests")
MAX_ATTEMPTS = 3
RETRY_BASE_SECONDS = 2
LOGGER = logging.getLogger("iceberg_maintenance")


def _retention_cutoff(days: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def nessie_gc_is_safe() -> bool:
    with urlopen(f"{NESSIE_API_URI}/api/v2/config", timeout=10) as response:
        config = json.loads(response.read().decode("utf-8"))
    with urlopen(f"{NESSIE_API_URI}/api/v2/trees", timeout=10) as response:
        trees = json.loads(response.read().decode("utf-8"))

    references = trees.get("references", [])
    default_branch = config.get("defaultBranch")
    safe = (
        not trees.get("hasMore", False)
        and len(references) == 1
        and references[0].get("type") == "BRANCH"
        and references[0].get("name") == default_branch
    )
    if not safe:
        LOGGER.warning(
            "Skipping file-deleting maintenance: Nessie references are not limited "
            "to the default branch %r: %s",
            default_branch,
            [reference.get("name") for reference in references],
        )
    return safe


def ensure_gc_enabled(
    spark,
    table: str,
    layer: str,
    sleep: Callable = time.sleep,
    max_attempts: int = MAX_ATTEMPTS,
) -> None:
    tags = {"layer": layer, "table": table.rsplit(".", 1)[-1], "operation": "enable_gc"}
    for attempt in range(1, max_attempts + 1):
        try:
            properties = spark.sql(
                f"SHOW TBLPROPERTIES {table} ('gc.enabled')"
            ).collect()
            if properties and str(properties[0]["value"]).lower() == "true":
                return
            spark.sql(
                f"ALTER TABLE {table} SET TBLPROPERTIES ('gc.enabled'='true')"
            ).collect()
            LOGGER.info("Enabled Iceberg file GC for %s", table)
            return
        except Exception as error:
            if not is_iceberg_commit_conflict(error) or attempt == max_attempts:
                raise
            LOGGER.warning(
                "Iceberg commit conflict enabling file GC for %s, retry %s/%s",
                table,
                attempt + 1,
                max_attempts,
            )
            sleep(RETRY_BASE_SECONDS * 2 ** (attempt - 1))


def build_procedure(table: str, operation: str, policy: LayerPolicy) -> str:
    """Build a maintenance procedure call for a validated table and policy."""
    if operation == "compact":
        return (
            f"CALL lake.system.rewrite_data_files("
            f"table => '{table}', "
            f"options => map('target-file-size-bytes', "
            f"'{policy.target_file_size_bytes}', 'min-input-files', "
            f"'{policy.min_input_files}'))"
        )
    if operation == "expire_snapshots":
        return (
            f"CALL lake.system.expire_snapshots("
            f"table => '{table}', "
            f"older_than => TIMESTAMP "
            f"'{_retention_cutoff(policy.snapshot_retention_days)}', "
            f"retain_last => {policy.retain_last_snapshots})"
        )
    if operation == "remove_orphan_files":
        return (
            f"CALL lake.system.remove_orphan_files("
            f"table => '{table}', "
            f"older_than => TIMESTAMP "
            f"'{_retention_cutoff(policy.orphan_retention_days)}')"
        )
    if operation == "rewrite_manifests":
        return f"CALL lake.system.rewrite_manifests(table => '{table}')"
    raise ValueError(f"Unsupported Iceberg maintenance operation: {operation}")


def is_iceberg_commit_conflict(error: BaseException) -> bool:
    """Recognize optimistic commit conflicts without retrying unrelated failures."""
    pending = [error]
    visited = set()
    conflict_messages = (
        "found conflicting files that can contain records matching",
        "conflicting data files",
        "concurrent update",
        "concurrent commit",
        "cannot determine history between starting snapshot",
        "deleted manifest",
    )

    while pending:
        current = pending.pop()
        if id(current) in visited:
            continue
        visited.add(id(current))

        class_name = current.__class__.__name__
        if class_name == "CommitFailedException" or class_name.endswith(
            ".CommitFailedException"
        ):
            return True
        message = str(current).lower()
        if class_name == "ValidationException" and any(
            phrase in message for phrase in conflict_messages
        ):
            return True

        for attribute in ("__cause__", "__context__", "java_exception"):
            nested = getattr(current, attribute, None)
            if nested is not None:
                pending.append(nested)

        get_cause = getattr(current, "getCause", None)
        if callable(get_cause):
            nested = get_cause()
            if nested is not None:
                pending.append(nested)
            get_class = getattr(current, "getClass", None)
            if callable(get_class):
                java_class = get_class()
                get_name = getattr(java_class, "getName", None)
                if callable(get_name):
                    java_class_name = get_name()
                    if java_class_name.endswith(".CommitFailedException"):
                        return True
                    if java_class_name.endswith(".ValidationException") and any(
                        phrase in message for phrase in conflict_messages
                    ):
                        return True
    return False


def emit_metric(
    name: str,
    value: int,
    metric_type: str,
    tags: dict[str, str],
) -> None:
    """Send a DogStatsD metric to the optional Prometheus StatsD exporter."""
    host = os.getenv("STATSD_HOST", "statsd-exporter")
    try:
        port = int(os.getenv("STATSD_PORT", "8125"))
        encoded_tags = ",".join(f"{key}:{value}" for key, value in tags.items())
        metric = f"{name}:{value}|{metric_type}|#{encoded_tags}".encode("utf-8")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.sendto(metric, (host, port))
    except (OSError, ValueError):
        LOGGER.warning("Could not send maintenance metric %s", name, exc_info=True)


def run_operation(
    spark,
    table: str,
    layer: str,
    operation: str,
    policy: LayerPolicy,
    metric: Callable = emit_metric,
    sleep: Callable = time.sleep,
    max_attempts: int = MAX_ATTEMPTS,
) -> None:
    """Re-plan a failed Iceberg procedure on bounded optimistic commit conflicts."""
    tags = {"layer": layer, "table": table.rsplit(".", 1)[-1], "operation": operation}
    for attempt in range(1, max_attempts + 1):
        started = time.monotonic()
        try:
            spark.sql(build_procedure(table, operation, policy)).collect()
        except Exception as error:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            if not is_iceberg_commit_conflict(error) or attempt == max_attempts:
                metric(
                    "iceberg_maintenance_operations",
                    1,
                    "c",
                    {**tags, "result": "failure"},
                )
                metric(
                    "iceberg_maintenance_operation_duration_seconds",
                    elapsed_ms,
                    "ms",
                    tags,
                )
                raise

            metric(
                "iceberg_maintenance_occ_retries",
                1,
                "c",
                {**tags, "attempt": str(attempt)},
            )
            LOGGER.warning(
                "Iceberg commit conflict for %s (%s), re-planning attempt %s/%s",
                table,
                operation,
                attempt + 1,
                max_attempts,
            )
            sleep(RETRY_BASE_SECONDS * 2 ** (attempt - 1))
            continue

        elapsed_ms = int((time.monotonic() - started) * 1000)
        metric(
            "iceberg_maintenance_operations",
            1,
            "c",
            {**tags, "result": "success"},
        )
        metric(
            "iceberg_maintenance_operation_duration_seconds",
            elapsed_ms,
            "ms",
            tags,
        )
        return


def maintain_table(spark, layer: str, table_name: str) -> None:
    """Run all configured maintenance procedures on an existing layer table."""
    policy = POLICIES[layer]
    if table_name not in policy.tables:
        raise ValueError(f"Table {table_name!r} is not configured for layer {layer!r}")

    table = f"lake.{layer}.{table_name}"
    if not spark.catalog.tableExists(table):
        LOGGER.warning("Skipping maintenance for missing Iceberg table %s", table)
        emit_metric(
            "iceberg_maintenance_operations",
            1,
            "c",
            {
                "layer": layer,
                "table": table_name,
                "operation": "maintenance",
                "result": "skipped",
            },
        )
        return

    gc_enabled = False
    for operation in OPERATIONS:
        if operation in {"expire_snapshots", "remove_orphan_files"}:
            if not nessie_gc_is_safe():
                emit_metric(
                    "iceberg_maintenance_operations",
                    1,
                    "c",
                    {
                        "layer": layer,
                        "table": table_name,
                        "operation": operation,
                        "result": "skipped",
                    },
                )
                continue
            if not gc_enabled:
                ensure_gc_enabled(spark, table, layer)
                gc_enabled = True
        run_operation(spark, table, layer, operation, policy)


def create_spark_session() -> "SparkSession":
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("iceberg-table-maintenance")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "rest")
        .config(
            "spark.sql.catalog.lake.uri",
            ICEBERG_REST_URI,
        )
        .config(
            "spark.sql.catalog.lake.warehouse",
            os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse"),
        )
        .config(
            "spark.sql.catalog.lake.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(
            "spark.sql.catalog.lake.s3.endpoint",
            os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        )
        .config(
            "spark.sql.catalog.lake.s3.access-key-id",
            os.getenv("S3_ACCESS_KEY", "admin"),
        )
        .config(
            "spark.sql.catalog.lake.s3.secret-access-key",
            os.getenv("S3_SECRET_KEY", "password"),
        )
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
    )
    for key, value in s3a_hadoop_config().items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def s3a_hadoop_config() -> dict[str, str]:
    endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    return {
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.access.key": os.getenv("S3_ACCESS_KEY", "admin"),
        "spark.hadoop.fs.s3a.secret.key": os.getenv("S3_SECRET_KEY", "password"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(
            urlsplit(endpoint).scheme == "https"
        ).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", required=True, choices=tuple(POLICIES))
    parser.add_argument("--table", help="Configured table name; defaults to every table in the layer")
    args = parser.parse_args()
    tables = (args.table,) if args.table else POLICIES[args.layer].tables
    invalid_tables = [table for table in tables if table not in POLICIES[args.layer].tables]
    if invalid_tables:
        parser.error(
            f"table(s) {', '.join(invalid_tables)!r} are not configured for layer {args.layer!r}"
        )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = create_spark_session()
    try:
        for table_name in tables:
            maintain_table(spark, args.layer, table_name)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
