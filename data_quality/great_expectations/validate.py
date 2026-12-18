"""
Great Expectations validation runner for the Lakehouse Platform.

Runs the expectation suites defined in ``expectations.py`` against live data:
  * ``lake.*`` tables are read from the Iceberg REST catalog (Nessie).
  * ``cassandra.lakehouse.*`` tables are read through the Spark Cassandra connector.

Exits with a non-zero status if any table is missing or any expectation fails,
so Airflow tasks fail instead of silently succeeding.

Usage (via spark-submit):
    validate.py --layer bronze|silver|gold|cassandra|all
    validate.py lake.silver.users lake.gold.wallet_summary
"""
import argparse
import os
import sys
from functools import reduce

# Add project root to path so ``data_quality`` is importable
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from data_quality.great_expectations.expectations import ALL_EXPECTATIONS

from pyspark.sql import SparkSession, functions as F


def build_spark():
    return (
        SparkSession.builder.appName("great-expectations-validation")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "rest")
        .config("spark.sql.catalog.lake.uri", os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg"))
        .config("spark.sql.catalog.lake.warehouse", os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse"))
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.s3.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"))
        .config("spark.sql.catalog.lake.s3.access-key-id", os.getenv("S3_ACCESS_KEY", "admin"))
        .config("spark.sql.catalog.lake.s3.secret-access-key", os.getenv("S3_SECRET_KEY", "password"))
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .config("spark.cassandra.connection.host", os.getenv("CASSANDRA_HOST", "cassandra"))
        .config("spark.cassandra.connection.port", os.getenv("CASSANDRA_PORT", "9042"))
        .getOrCreate()
    )


def load_table(spark, table_key):
    if table_key.startswith("lake."):
        return spark.table(table_key)
    if table_key.startswith("cassandra."):
        table = table_key.rsplit(".", 1)[-1]
        keyspace = table_key.split(".")[1]
        return (
            spark.read.format("org.apache.spark.sql.cassandra")
            .options(table=table, keyspace=keyspace)
            .load()
        )
    raise ValueError(f"Unsupported table source for validation: {table_key}")


def _missing_columns(cols, wanted):
    return [c for c in wanted if c not in cols]


def evaluate(df, exp):
    """Evaluate a single expectation against a Spark DataFrame.

    Returns (success: bool, detail: str).
    """
    etype = exp["expectation_type"]
    kw = exp.get("kwargs", {})
    cols = set(df.columns)

    if etype == "expect_table_columns_to_match_set":
        expected = set(kw["column_set"])
        missing = sorted(expected - cols)
        extra = sorted(cols - expected)
        return (not missing and not extra), f"missing={missing} extra={extra}"

    if etype == "expect_table_row_count_to_be_between":
        n = df.count()
        lo = kw.get("min_value")
        hi = kw.get("max_value")
        ok = (lo is None or n >= lo) and (hi is None or n <= hi)
        return ok, f"rows={n} (min={lo}, max={hi})"

    if etype == "expect_column_values_to_not_be_null":
        c = kw["column"]
        if _missing_columns(cols, [c]):
            return False, f"column missing: {c}"
        bad = df.filter(F.col(c).isNull()).count()
        return bad == 0, f"nulls={bad}"

    if etype == "expect_column_values_to_be_unique":
        c = kw["column"]
        if _missing_columns(cols, [c]):
            return False, f"column missing: {c}"
        dup_values = (
            df.filter(F.col(c).isNotNull())
            .groupBy(c)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        return dup_values == 0, f"duplicate_values={dup_values}"

    if etype == "expect_compound_columns_to_be_unique":
        column_list = kw["column_list"]
        missing = _missing_columns(cols, column_list)
        if missing:
            return False, f"columns missing: {missing}"
        dup_keys = (
            df.groupBy(*column_list)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        return dup_keys == 0, f"duplicate_key_combinations={dup_keys}"

    if etype == "expect_column_values_to_match_regex":
        c = kw["column"]
        regex = kw["regex"]
        if _missing_columns(cols, [c]):
            return False, f"column missing: {c}"
        bad = df.filter(F.col(c).isNotNull() & ~F.col(c).rlike(regex)).count()
        return bad == 0, f"non_matching={bad}"

    if etype == "expect_column_values_to_be_in_set":
        c = kw["column"]
        value_set = kw["value_set"]
        if _missing_columns(cols, [c]):
            return False, f"column missing: {c}"
        bad = df.filter(F.col(c).isNotNull() & ~F.col(c).isin(value_set)).count()
        return bad == 0, f"unexpected_values={bad}"

    if etype == "expect_column_values_to_be_between":
        c = kw["column"]
        lo = kw.get("min_value")
        hi = kw.get("max_value")
        if _missing_columns(cols, [c]):
            return False, f"column missing: {c}"
        numeric = F.col(c).cast("double")
        parts = []
        if lo is not None:
            parts.append(numeric < float(lo))
        if hi is not None:
            parts.append(numeric > float(hi))
        if not parts:
            bad = 0
        else:
            out_of_range = reduce(lambda a, b: a | b, parts)
            bad = df.filter(F.col(c).isNotNull() & out_of_range).count()
        return bad == 0, f"out_of_range={bad} (min={lo}, max={hi})"

    raise ValueError(f"Unknown expectation type: {etype}")


def validate_table(spark, table_key):
    if table_key not in ALL_EXPECTATIONS:
        print(f"FAIL {table_key}: no expectations registered")
        return False

    expectations = ALL_EXPECTATIONS[table_key]
    try:
        df = load_table(spark, table_key)
        df.cache()
        row_count = df.count()
    except Exception as exc:  # missing table / unreadable table must fail hard
        print(f"FAIL {table_key}: unable to read table: {exc}")
        return False

    print(f"\n=== Validating {table_key} (rows={row_count}) ===")
    failures = 0
    for exp in expectations:
        etype = exp["expectation_type"]
        try:
            ok, detail = evaluate(df, exp)
        except Exception as exc:
            ok, detail = False, f"error: {exc}"
        status = "PASS" if ok else "FAIL"
        target = exp.get("kwargs", {}).get("column")
        if target is None:
            target = exp.get("kwargs", {}).get("column_list", "")
        print(f"  [{status}] {etype} {target} -> {detail}")
        if not ok:
            failures += 1

    df.unpersist()
    passed = len(expectations) - failures
    print(f"{table_key}: {passed}/{len(expectations)} expectations passed")
    return failures == 0


def resolve_tables(args):
    if args.tables:
        return args.tables
    prefixes = {
        "bronze": ("lake.bronze.",),
        "silver": ("lake.silver.",),
        "gold": ("lake.gold.",),
        "cassandra": ("cassandra.lakehouse.",),
        "all": ("lake.bronze.", "lake.silver.", "lake.gold.", "cassandra.lakehouse."),
    }[args.layer]
    return [k for k in ALL_EXPECTATIONS if k.startswith(prefixes)]


def main():
    parser = argparse.ArgumentParser(description="Spark-backed Great Expectations validation runner")
    parser.add_argument("tables", nargs="*", help="Explicit table keys to validate")
    parser.add_argument(
        "--layer",
        choices=["bronze", "silver", "gold", "cassandra", "all"],
        default="all",
        help="Validate all tables in a layer",
    )
    args = parser.parse_args()

    tables = resolve_tables(args)
    if not tables:
        print("No tables selected for validation")
        sys.exit(2)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Great Expectations validation: {len(tables)} table(s)")
    all_ok = True
    for table_key in tables:
        if not validate_table(spark, table_key):
            all_ok = False

    spark.stop()
    if not all_ok:
        print("\nVALIDATION FAILED")
        sys.exit(1)
    print("\nALL VALIDATIONS PASSED")


if __name__ == "__main__":
    main()
