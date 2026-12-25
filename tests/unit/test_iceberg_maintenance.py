from datetime import datetime, timedelta, timezone
import json

import pytest

import lakehouse.iceberg.maintenance as maintenance
from lakehouse.iceberg.maintenance import (
    OPERATIONS,
    POLICIES,
    build_procedure,
    ensure_gc_enabled,
    is_iceberg_commit_conflict,
    maintain_table,
    nessie_gc_is_safe,
    run_operation,
    s3a_hadoop_config,
)


@pytest.mark.parametrize("layer", ("bronze", "silver", "gold"))
def test_each_layer_has_distinct_maintenance_policy(layer):
    assert POLICIES[layer].tables
    assert POLICIES[layer].target_file_size_bytes > 0
    assert POLICIES[layer].orphan_retention_days >= 7


def test_layer_policies_use_distinct_file_sizes_and_conservative_retention():
    assert len({policy.target_file_size_bytes for policy in POLICIES.values()}) == 3
    assert [len(POLICIES[layer].tables) for layer in ("bronze", "silver", "gold")] == [
        8,
        8,
        7,
    ]
    assert POLICIES["bronze"].orphan_retention_days == 14
    assert POLICIES["gold"].orphan_retention_days == 30
    assert POLICIES["gold"].retain_last_snapshots > POLICIES["bronze"].retain_last_snapshots


def test_orphan_cleanup_configures_hadoop_s3a_for_s3_table_locations(monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT", "https://object-store.example")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret")

    config = s3a_hadoop_config()

    assert config["spark.hadoop.fs.s3.impl"] == "org.apache.hadoop.fs.s3a.S3AFileSystem"
    assert config["spark.hadoop.fs.s3a.endpoint"] == "https://object-store.example"
    assert config["spark.hadoop.fs.s3a.access.key"] == "test-access"
    assert config["spark.hadoop.fs.s3a.secret.key"] == "test-secret"
    assert config["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert config["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"


def test_procedures_apply_layer_retention_and_compaction_policy():
    policy = POLICIES["gold"]
    assert "target-file-size-bytes', '536870912'" in build_procedure(
        "lake.gold.daily_symbol_stats", "compact", policy
    )
    expire_sql = build_procedure("lake.gold.daily_symbol_stats", "expire_snapshots", policy)
    expire_cutoff = datetime.strptime(
        expire_sql.split("older_than => TIMESTAMP '", 1)[1].split("'", 1)[0],
        "%Y-%m-%d %H:%M:%S",
    ).replace(tzinfo=timezone.utc)
    assert timedelta(days=30) - timedelta(seconds=2) <= datetime.now(
        timezone.utc
    ) - expire_cutoff <= timedelta(days=30) + timedelta(seconds=2)
    assert "retain_last => 20" in build_procedure(
        "lake.gold.daily_symbol_stats", "expire_snapshots", policy
    )
    orphan_sql = build_procedure("lake.gold.daily_symbol_stats", "remove_orphan_files", policy)
    orphan_cutoff = datetime.strptime(
        orphan_sql.split("older_than => TIMESTAMP '", 1)[1].split("'", 1)[0],
        "%Y-%m-%d %H:%M:%S",
    ).replace(tzinfo=timezone.utc)
    assert timedelta(days=30) - timedelta(seconds=2) <= datetime.now(
        timezone.utc
    ) - orphan_cutoff <= timedelta(days=30) + timedelta(seconds=2)
    assert "rewrite_manifests" in build_procedure(
        "lake.gold.daily_symbol_stats", "rewrite_manifests", policy
    )
    assert len(OPERATIONS) == 4


def test_commit_conflicts_are_retried_with_a_fresh_procedure_plan():
    class CommitFailedException(Exception):
        pass

    class Spark:
        def __init__(self):
            self.calls = 0
            self.statements = []

        def sql(self, statement):
            self.calls += 1
            self.statements.append(statement)
            if self.calls == 1:
                raise CommitFailedException("concurrent Iceberg commit")
            return self

        def collect(self):
            return []

    spark = Spark()
    metrics = []
    delays = []
    run_operation(
        spark,
        "lake.silver.users",
        "silver",
        "compact",
        POLICIES["silver"],
        metric=lambda *args: metrics.append(args),
        sleep=delays.append,
    )

    assert spark.calls == 2
    assert spark.statements[0] == spark.statements[1]
    assert delays == [2]
    assert any(metric[0] == "iceberg_maintenance_occ_retries" for metric in metrics)
    assert any(
        metric[0] == "iceberg_maintenance_operations"
        and metric[3]["result"] == "success"
        for metric in metrics
    )
    assert any(
        metric[0] == "iceberg_maintenance_operation_duration_seconds"
        and metric[2] == "ms"
        for metric in metrics
    )


def test_unrelated_failure_is_not_retried():
    class Spark:
        def sql(self, statement):
            raise RuntimeError("catalog unavailable")

    metrics = []
    with pytest.raises(RuntimeError, match="catalog unavailable"):
        run_operation(
            Spark(),
            "lake.silver.users",
            "silver",
            "compact",
            POLICIES["silver"],
            metric=lambda *args: metrics.append(args),
            sleep=lambda _: pytest.fail("unrelated failures must not be retried"),
        )
    assert any(
        metric[0] == "iceberg_maintenance_operations"
        and metric[3]["result"] == "failure"
        for metric in metrics
    )


def test_exhausted_commit_conflicts_fail_after_bounded_attempts():
    class CommitFailedException(Exception):
        pass

    class Spark:
        def __init__(self):
            self.calls = 0

        def sql(self, statement):
            self.calls += 1
            raise CommitFailedException("concurrent Iceberg commit")

    spark = Spark()
    with pytest.raises(CommitFailedException):
        run_operation(
            spark,
            "lake.silver.users",
            "silver",
            "compact",
            POLICIES["silver"],
            metric=lambda *args: None,
            sleep=lambda _: None,
            max_attempts=3,
        )
    assert spark.calls == 3


def test_non_conflicting_validation_error_is_not_classified_for_retry():
    class ValidationException(Exception):
        pass

    assert not is_iceberg_commit_conflict(ValidationException("invalid table schema"))
    assert is_iceberg_commit_conflict(
        ValidationException("Found conflicting data files during validation")
    )
    assert is_iceberg_commit_conflict(
        ValidationException(
            "Cannot determine history between starting snapshot 10 and ancestor 5"
        )
    )
    assert is_iceberg_commit_conflict(
        ValidationException("Deleted manifest was not found in the latest snapshot")
    )


def test_stale_snapshot_validation_conflict_is_replanned():
    class ValidationException(Exception):
        pass

    class Spark:
        def __init__(self):
            self.calls = 0

        def sql(self, statement):
            self.calls += 1
            if self.calls == 1:
                raise ValidationException(
                    "Cannot determine history between starting snapshot 10 and ancestor 5"
                )
            return self

        def collect(self):
            return []

    spark = Spark()
    delays = []
    run_operation(
        spark,
        "lake.bronze.users_raw",
        "bronze",
        "compact",
        POLICIES["bronze"],
        metric=lambda *args: None,
        sleep=delays.append,
    )

    assert spark.calls == 2
    assert delays == [2]


def test_commit_conflict_is_detected_through_wrapped_exception():
    class CommitFailedException(Exception):
        pass

    try:
        raise CommitFailedException("optimistic commit conflict")
    except CommitFailedException as cause:
        error = RuntimeError("Spark wrapper")
        error.__cause__ = cause

    assert is_iceberg_commit_conflict(error)


def test_gc_enable_retries_conflicting_metadata_updates():
    class CommitFailedException(Exception):
        pass

    class Result:
        def __init__(self, rows):
            self.rows = rows

        def collect(self):
            return self.rows

    class Spark:
        def __init__(self):
            self.statements = []
            self.alter_attempts = 0

        def sql(self, statement):
            self.statements.append(statement)
            if statement.startswith("SHOW"):
                return Result([{"value": "false"}])
            self.alter_attempts += 1
            if self.alter_attempts == 1:
                raise CommitFailedException("concurrent Iceberg commit")
            return Result([])

    spark = Spark()
    delays = []
    ensure_gc_enabled(spark, "lake.bronze.users_raw", "bronze", sleep=delays.append)

    assert spark.alter_attempts == 2
    assert delays == [2]


def test_nessie_gc_is_safe_only_with_the_single_default_branch(monkeypatch):
    responses = {
        "http://nessie:19120/api/v2/config": {"defaultBranch": "main"},
        "http://nessie:19120/api/v2/trees": {
            "hasMore": False,
            "references": [{"type": "BRANCH", "name": "main"}],
        },
    }

    class Response:
        def __init__(self, value):
            self.content = json.dumps(value).encode()

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return self.content

    monkeypatch.setattr(maintenance, "NESSIE_API_URI", "http://nessie:19120")
    monkeypatch.setattr(
        maintenance,
        "urlopen",
        lambda url, **_kwargs: Response(responses[url]),
    )
    assert nessie_gc_is_safe()

    responses["http://nessie:19120/api/v2/trees"]["references"].append(
        {"type": "TAG", "name": "release"}
    )
    assert not nessie_gc_is_safe()


def test_missing_tables_are_explicitly_skipped(monkeypatch):
    class Catalog:
        def tableExists(self, table):
            return False

    class Spark:
        catalog = Catalog()

    metrics = []
    monkeypatch.setattr(maintenance, "emit_metric", lambda *args: metrics.append(args))
    maintain_table(Spark(), "bronze", "users_raw")

    assert metrics[0][3]["result"] == "skipped"


def test_existing_table_runs_all_maintenance_procedures(monkeypatch):
    class Catalog:
        def tableExists(self, table):
            return True

    class Spark:
        catalog = Catalog()

        def __init__(self):
            self.statements = []
            self.result = []

        def sql(self, statement):
            self.statements.append(statement)
            self.result = [{"value": "false"}] if statement.startswith("SHOW") else []
            return self

        def collect(self):
            return self.result

    spark = Spark()
    monkeypatch.setattr(maintenance, "emit_metric", lambda *args: None)
    monkeypatch.setattr(maintenance, "nessie_gc_is_safe", lambda: True)
    maintain_table(spark, "gold", "daily_symbol_stats")

    assert len(spark.statements) == 6
    assert spark.statements[1] == "SHOW TBLPROPERTIES lake.gold.daily_symbol_stats ('gc.enabled')"
    assert spark.statements[2] == (
        "ALTER TABLE lake.gold.daily_symbol_stats SET TBLPROPERTIES ('gc.enabled'='true')"
    )
    procedures = [
        query.split("lake.system.", 1)[1].split("(", 1)[0]
        for query in spark.statements
        if query.startswith("CALL lake.system.")
    ]
    assert procedures == [
        "rewrite_data_files",
        "expire_snapshots",
        "remove_orphan_files",
        "rewrite_manifests",
    ]
    assert all("lake.gold.daily_symbol_stats" in query for query in spark.statements)


def test_additional_nessie_refs_skip_file_deleting_procedures(monkeypatch):
    class Catalog:
        def tableExists(self, _table):
            return True

    class Spark:
        catalog = Catalog()

    operations = []
    metrics = []
    monkeypatch.setattr(maintenance, "nessie_gc_is_safe", lambda: False)
    monkeypatch.setattr(maintenance, "run_operation", lambda *args: operations.append(args[3]))
    monkeypatch.setattr(maintenance, "emit_metric", lambda *args: metrics.append(args))
    maintain_table(Spark(), "bronze", "users_raw")

    assert operations == ["compact", "rewrite_manifests"]
    skipped = {
        metric[3]["operation"]
        for metric in metrics
        if metric[3]["result"] == "skipped"
    }
    assert skipped == {"expire_snapshots", "remove_orphan_files"}


def test_unconfigured_table_is_rejected():
    with pytest.raises(ValueError, match="not configured"):
        maintain_table(object(), "silver", "users_raw")
