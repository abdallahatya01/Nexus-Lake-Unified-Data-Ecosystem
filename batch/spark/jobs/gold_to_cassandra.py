"""
Gold to Cassandra sync job.
Writes aggregated gold Iceberg tables to Cassandra for low-latency serving.
"""
import os
from pyspark.sql import SparkSession, functions as F

WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/")
NESSIE_URI = os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = os.getenv("CASSANDRA_PORT", "9042")

spark = (
    SparkSession.builder.appName("gold-to-cassandra")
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
    .config("spark.cassandra.connection.host", CASSANDRA_HOST)
    .config("spark.cassandra.connection.port", CASSANDRA_PORT)
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

KEYSPACE = "lakehouse"

# ---------------------------------------------------------------------------
# user_activity: from audit_log and trades (denormalized time-series)
# ---------------------------------------------------------------------------
trades_df = spark.table("lake.silver.crypto_trades")
user_activity = (
    trades_df.select(
        F.col("user_id"),
        F.to_date("event_time").cast("string").alias("event_date"),
        F.col("event_time").cast("timestamp"),
        F.col("side").alias("event_type"),
        F.col("symbol"),
        F.col("total").cast("decimal(38,18)").alias("amount"),
        F.lit("USD").alias("currency"),
        F.lit("api").alias("channel"),
        F.lit("0.0.0.0").alias("ip_address"),
        F.lit("spark-batch").alias("user_agent"),
    )
)
user_activity.write \
    .format("org.apache.spark.sql.cassandra") \
    .mode("append") \
    .options(table="user_activity", keyspace=KEYSPACE) \
    .save()
print("Cassandra user_activity written")

# ---------------------------------------------------------------------------
# order_book_snapshots: from market_data
# ---------------------------------------------------------------------------
market_df = spark.table("lake.silver.market_data")
order_book = (
    market_df.select(
        F.col("symbol"),
        F.col("event_time").cast("timestamp").alias("snapshot_time"),
        F.col("bid").cast("decimal(38,18)").alias("bid_price"),
        F.lit(1.0).cast("decimal(38,18)").alias("bid_qty"),
        F.col("ask").cast("decimal(38,18)").alias("ask_price"),
        F.lit(1.0).cast("decimal(38,18)").alias("ask_qty"),
        (F.col("ask") - F.col("bid")).cast("decimal(38,18)").alias("spread"),
        ((F.col("bid") + F.col("ask")) / 2).cast("decimal(38,18)").alias("mid_price"),
    )
)
order_book.write \
    .format("org.apache.spark.sql.cassandra") \
    .mode("append") \
    .options(table="order_book_snapshots", keyspace=KEYSPACE) \
    .save()
print("Cassandra order_book_snapshots written")

# ---------------------------------------------------------------------------
# user_holdings: from gold wallet_summary
# ---------------------------------------------------------------------------
wallet_df = spark.table("lake.gold.wallet_summary")
portfolios_df = (
    spark.table("lake.silver.portfolios")
    .select("user_id", "portfolio_id")
    .dropDuplicates(["user_id"])
)
user_holdings = (
    wallet_df.join(portfolios_df, "user_id", "left")
    .select(
        F.col("user_id"),
        F.col("currency").alias("symbol"),
        F.col("portfolio_id"),
        F.col("available_balance").cast("decimal(38,18)").alias("total_quantity"),
        F.col("available_balance").cast("decimal(38,18)").alias("avg_cost"),
        F.col("available_balance").cast("decimal(38,18)").alias("last_price"),
        F.lit(0).cast("decimal(38,18)").alias("unrealized_pnl"),
        F.lit(0).cast("decimal(38,18)").alias("realized_pnl"),
        F.col("last_updated").cast("timestamp").alias("updated_at"),
    )
)
user_holdings.write \
    .format("org.apache.spark.sql.cassandra") \
    .mode("append") \
    .options(table="user_holdings", keyspace=KEYSPACE) \
    .save()
print("Cassandra user_holdings written")

# ---------------------------------------------------------------------------
# daily_trade_stats: from gold daily_symbol_stats
# ---------------------------------------------------------------------------
daily_df = spark.table("lake.gold.daily_symbol_stats")
daily_trade_stats = (
    daily_df.select(
        F.col("symbol"),
        F.col("trade_date").cast("string").alias("trade_date"),
        F.col("total_trades").cast("bigint").alias("trade_count"),
        F.col("buy_volume").cast("decimal(38,18)"),
        F.col("sell_volume").cast("decimal(38,18)"),
        F.col("total_volume").cast("decimal(38,18)"),
        F.col("avg_price").cast("decimal(38,18)"),
        F.col("min_price").cast("decimal(38,18)"),
        F.col("max_price").cast("decimal(38,18)"),
        F.col("vwap").cast("decimal(38,18)"),
        F.col("unique_traders").cast("bigint"),
    )
)
daily_trade_stats.write \
    .format("org.apache.spark.sql.cassandra") \
    .mode("append") \
    .options(table="daily_trade_stats", keyspace=KEYSPACE) \
    .save()
print("Cassandra daily_trade_stats written")

# ---------------------------------------------------------------------------
# price_alerts: placeholder from users (empty template for alerting service)
# ---------------------------------------------------------------------------
users_df = spark.table("lake.silver.users")
price_alerts = users_df.select(
    F.col("user_id"),
    F.lit(0).cast("bigint").alias("alert_id"),
    F.lit("BTC-USD").alias("symbol"),
    F.lit(0).cast("decimal(38,18)").alias("target_price"),
    F.lit("above").alias("condition_type"),
    F.lit(False).alias("is_active"),
    F.lit(None).cast("timestamp").alias("triggered_at"),
    F.current_timestamp().alias("created_at"),
).limit(0)  # Template only; alerts are managed by the alerting service
price_alerts.write \
    .format("org.apache.spark.sql.cassandra") \
    .mode("append") \
    .options(table="price_alerts", keyspace=KEYSPACE) \
    .save()
print("Cassandra price_alerts written")

spark.stop()
