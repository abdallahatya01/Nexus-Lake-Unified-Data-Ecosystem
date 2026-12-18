"""
Bronze to Silver transformation.
Reads raw Debezium CDC payloads from Iceberg bronze tables and writes
cleaned, typed silver tables to the Nessie catalog.
"""
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/")
NESSIE_URI = os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg")

spark = (
    SparkSession.builder.appName("bronze-to-silver")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "rest")
    .config("spark.sql.catalog.lake.uri", NESSIE_URI)
    .config("spark.sql.catalog.lake.warehouse", WAREHOUSE)
    .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"))
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "admin"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "password"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Ensure namespaces exist
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

# ---------------------------------------------------------------------------
# Helper: parse Debezium envelope
# ---------------------------------------------------------------------------
def parse_debezium(df, schema, pk_col, table_name):
    """Parse Debezium JSON envelope into a typed DataFrame with CDC metadata."""
    envelope_schema = StructType([
        StructField("before", schema, True),
        StructField("after", schema, True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
    ])
    envelope_json = F.coalesce(
        F.get_json_object(F.col("payload"), "$.payload"),
        F.col("payload"),
    )
    parsed = df.withColumn(
        "payload_json",
        F.from_json(envelope_json, envelope_schema),
    )
    return (
        parsed.select(
            *[F.coalesce(
                F.col(f"payload_json.after.{c.name}"),
                F.col(f"payload_json.before.{c.name}"),
            ).alias(c.name) for c in schema.fields],
            F.col("payload_json.op").alias("_cdc_operation"),
            F.timestamp_millis(F.col("payload_json.ts_ms")).alias("_cdc_timestamp"),
            F.col("message_key"),
            F.col("kafka_timestamp"),
        )
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_source_table", F.lit(table_name))
    )

# ---------------------------------------------------------------------------
# Define schemas for each source table (Debezium 'after' structure)
# ---------------------------------------------------------------------------
users_schema = StructType([
    StructField("user_id", LongType(), False, {"table": "users"}),
    StructField("email", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("kyc_status", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
])

portfolios_schema = StructType([
    StructField("portfolio_id", LongType(), False, {"table": "portfolios"}),
    StructField("user_id", LongType(), True),
    StructField("name", StringType(), True),
    StructField("base_currency", StringType(), True),
    StructField("risk_tolerance", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
])

crypto_trades_schema = StructType([
    StructField("trade_id", LongType(), False, {"table": "crypto_trades"}),
    StructField("user_id", LongType(), True),
    StructField("portfolio_id", LongType(), True),
    StructField("symbol", StringType(), True),
    StructField("side", StringType(), True),
    StructField("price", DecimalType(20, 8), True),
    StructField("quantity", DecimalType(20, 8), True),
    StructField("fee", DecimalType(20, 8), True),
    StructField("total", DecimalType(20, 8), True),
    StructField("event_time", TimestampType(), True),
])

transactions_schema = StructType([
    StructField("transaction_id", LongType(), False, {"table": "transactions"}),
    StructField("user_id", LongType(), True),
    StructField("portfolio_id", LongType(), True),
    StructField("type", StringType(), True),
    StructField("amount", DecimalType(20, 8), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("reference_id", LongType(), True),
    StructField("created_at", TimestampType(), True),
])

market_data_schema = StructType([
    StructField("symbol", StringType(), False, {"table": "market_data"}),
    StructField("price", DecimalType(20, 8), True),
    StructField("bid", DecimalType(20, 8), True),
    StructField("ask", DecimalType(20, 8), True),
    StructField("volume_24h", DecimalType(20, 8), True),
    StructField("change_24h_pct", DecimalType(10, 4), True),
    StructField("high_24h", DecimalType(20, 8), True),
    StructField("low_24h", DecimalType(20, 8), True),
    StructField("event_time", TimestampType(), True),
])

risk_metrics_schema = StructType([
    StructField("metric_id", LongType(), False, {"table": "risk_metrics"}),
    StructField("user_id", LongType(), True),
    StructField("portfolio_id", LongType(), True),
    StructField("var_95", DecimalType(20, 8), True),
    StructField("expected_shortfall", DecimalType(20, 8), True),
    StructField("beta", DecimalType(10, 4), True),
    StructField("sharpe_ratio", DecimalType(10, 4), True),
    StructField("max_drawdown", DecimalType(20, 8), True),
    StructField("calculated_at", TimestampType(), True),
])

wallets_schema = StructType([
    StructField("wallet_id", LongType(), False, {"table": "wallets"}),
    StructField("user_id", LongType(), True),
    StructField("currency", StringType(), True),
    StructField("balance", DecimalType(20, 8), True),
    StructField("locked_balance", DecimalType(20, 8), True),
    StructField("address", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
])

audit_log_schema = StructType([
    StructField("log_id", LongType(), False, {"table": "audit_log"}),
    StructField("table_name", StringType(), True),
    StructField("record_id", LongType(), True),
    StructField("operation", StringType(), True),
    StructField("old_values", StringType(), True),
    StructField("new_values", StringType(), True),
    StructField("changed_by", LongType(), True),
    StructField("changed_at", TimestampType(), True),
])

TABLE_SCHEMAS = {
    "users": (users_schema, ["user_id"]),
    "portfolios": (portfolios_schema, ["portfolio_id"]),
    "crypto_trades": (crypto_trades_schema, ["trade_id"]),
    "transactions": (transactions_schema, ["transaction_id"]),
    "market_data": (market_data_schema, ["symbol", "event_time"]),
    "risk_metrics": (risk_metrics_schema, ["metric_id"]),
    "wallets": (wallets_schema, ["wallet_id"]),
    "audit_log": (audit_log_schema, ["log_id"]),
}

REQUIRED_COLUMNS = {
    "users": ["user_id", "email"],
    "portfolios": ["portfolio_id", "user_id", "name"],
    "crypto_trades": ["trade_id", "user_id", "symbol", "price", "quantity", "total", "event_time"],
    "transactions": ["transaction_id", "user_id", "type", "amount", "created_at"],
    "market_data": ["symbol", "price", "event_time"],
    "risk_metrics": ["metric_id", "user_id", "var_95", "calculated_at"],
    "wallets": ["wallet_id", "user_id", "currency", "balance"],
    "audit_log": ["log_id", "table_name", "record_id", "operation", "changed_at"],
}

# ---------------------------------------------------------------------------
# Process each bronze table into silver
# ---------------------------------------------------------------------------
for table_name, (schema, pk_cols) in TABLE_SCHEMAS.items():
    bronze_table = f"lake.bronze.{table_name}_raw"
    silver_table = f"lake.silver.{table_name}"

    bronze_df = spark.table(bronze_table)
    silver_df = parse_debezium(bronze_df, schema, pk_cols[0], table_name)

    # Deduplicate: keep latest CDC record per primary key (deletes included so
    # they correctly supersede earlier inserts/updates)
    window = Window.partitionBy(*pk_cols).orderBy(
        F.col("_cdc_timestamp").desc_nulls_last(),
        F.col("kafka_timestamp").desc_nulls_last(),
    )
    silver_df = (
        silver_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Drop records whose latest CDC operation is a delete and enforce required columns
    valid = F.col("_cdc_operation").isNotNull() & (F.col("_cdc_operation") != "d")
    for col_name in REQUIRED_COLUMNS.get(table_name, []):
        valid = valid & F.col(col_name).isNotNull()
    silver_df = silver_df.filter(valid)

    # Write to silver (overwrite mode for full refresh; use merge for incremental in prod)
    silver_df.writeTo(silver_table).createOrReplace()

    print(f"Silver table {silver_table} written: {silver_df.count()} rows")

spark.stop()
