# Iceberg
Nessie catalog is configured in Compose. Spark creates `lake.bronze` and writes raw Kafka payloads to `lake.bronze.crypto_trades_raw`. Create the `warehouse` bucket in SeaweedFS before writing; bucket provisioning is intentionally left as an explicit setup step.

## Table maintenance

`maintenance_policies.json` is the shared inventory and per-layer policy used by the Spark maintenance job and the Airflow DAG. The daily `iceberg_table_maintenance` DAG creates one task per configured table; it can also be triggered manually in Airflow. Missing tables are logged and counted as skipped.

The job calls Iceberg's `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files`, and `rewrite_manifests` procedures. Bronze targets 128 MiB files with a 14-day snapshot/orphan age; Silver targets 256 MiB with a 14-day age; Gold targets 512 MiB with a 30-day age. Snapshot expiration also preserves the configured minimum snapshot count. Conservative orphan-file ages protect files from active writers.

Orphan cleanup uses Hadoop S3A to list the existing `s3://` table locations. The maintenance submission includes the Hadoop AWS connector and configures its `s3` scheme alias, endpoint, and credentials from the existing S3 environment variables.

Nessie disables Iceberg file garbage collection by default because files may still be referenced by another branch or tag. Before snapshot expiration or orphan removal, the job checks that the default branch is the catalog's only reference and enables `gc.enabled` on that table. If other references exist, those two file-deleting procedures are explicitly skipped and metered; compaction and manifest rewriting still run. This avoids deleting files visible from another Nessie reference.

Only recognized optimistic commit conflicts are retried, at most three attempts with exponential backoff. Each attempt invokes the procedure again so Iceberg can plan against current table metadata. Non-conflict errors and exhausted retries fail the Airflow task. Operation counts, durations, OCC retries, and Airflow task outcomes are emitted through the optional StatsD exporter and shown in the provisioned Iceberg Maintenance Grafana dashboard.

The job is intentionally separate from streaming and batch writers. Run its focused tests with `python -m pytest tests/unit/test_iceberg_maintenance.py`.
