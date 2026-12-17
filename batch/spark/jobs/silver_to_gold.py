"""
Silver to Gold transformation.
Builds advanced aggregated gold tables from silver Iceberg tables in Nessie.
Includes: user portfolio summary, daily symbol stats, user risk profile,
wallet summary, top symbols, hourly market summary, audit summary.
"""
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *

WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/")
NESSIE_URI = os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg")

spark = (
    SparkSession.builder.appName("silver-to-gold")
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

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

# ---------------------------------------------------------------------------
# 1. user_portfolio_summary
# ---------------------------------------------------------------------------
users_df = spark.table("lake.silver.users")
portfolios_df = spark.table("lake.silver.portfolios")
trades_df = spark.table("lake.silver.crypto_trades")
transactions_df = spark.table("lake.silver.transactions")
wallets_df = spark.table("lake.silver.wallets")

trade_agg = (
    trades_df.groupBy("portfolio_id")
    .agg(
        F.count("*").alias("total_trades"),
        F.sum(F.when(F.col("side") == "BUY", F.col("total")).otherwise(0)).alias("buy_volume"),
        F.sum(F.when(F.col("side") == "SELL", F.col("total")).otherwise(0)).alias("sell_volume"),
        F.sum("fee").alias("total_fees"),
        F.max("event_time").alias("last_trade_at"),
    )
)

tx_agg = (
    transactions_df.groupBy("portfolio_id")
    .agg(
        F.sum(F.when(F.col("type") == "DEPOSIT", F.col("amount")).otherwise(0)).alias("total_deposits"),
        F.sum(F.when(F.col("type") == "WITHDRAWAL", F.col("amount")).otherwise(0)).alias("total_withdrawals"),
    )
)

user_portfolio_summary = (
    portfolios_df.alias("p")
    .join(users_df.alias("u"), F.col("p.user_id") == F.col("u.user_id"), "left")
    .join(trade_agg.alias("t"), F.col("p.portfolio_id") == F.col("t.portfolio_id"), "left")
    .join(tx_agg.alias("x"), F.col("p.portfolio_id") == F.col("x.portfolio_id"), "left")
    .select(
        F.col("u.user_id"),
        F.col("p.portfolio_id"),
        F.col("p.name").alias("portfolio_name"),
        F.col("p.base_currency"),
        F.coalesce(F.col("t.total_trades"), F.lit(0)).alias("total_trades"),
        (F.coalesce(F.col("t.buy_volume"), F.lit(0)) + F.coalesce(F.col("t.sell_volume"), F.lit(0))).alias("total_volume"),
        F.coalesce(F.col("t.total_fees"), F.lit(0)).alias("total_fees"),
        F.lit(0).alias("realized_pnl"),
        F.lit(0).alias("unrealized_pnl"),
        F.coalesce(F.col("x.total_deposits"), F.lit(0)).alias("total_deposits"),
        F.coalesce(F.col("x.total_withdrawals"), F.lit(0)).alias("total_withdrawals"),
        (F.coalesce(F.col("x.total_deposits"), F.lit(0)) - F.coalesce(F.col("x.total_withdrawals"), F.lit(0))).alias("net_position"),
        F.col("t.last_trade_at"),
        F.col("p.risk_tolerance"),
        F.col("u.kyc_status"),
        F.col("u.country_code"),
        F.current_timestamp().alias("updated_at"),
    )
)

user_portfolio_summary.writeTo("lake.gold.user_portfolio_summary").createOrReplace()
print("gold.user_portfolio_summary written")

# ---------------------------------------------------------------------------
# 2. daily_symbol_stats
# ---------------------------------------------------------------------------
daily_symbol_stats = (
    trades_df.withColumn("trade_date", F.to_date("event_time"))
    .groupBy("symbol", "trade_date")
    .agg(
        F.count("*").alias("total_trades"),
        F.sum(F.when(F.col("side") == "BUY", 1).otherwise(0)).alias("buy_trades"),
        F.sum(F.when(F.col("side") == "SELL", 1).otherwise(0)).alias("sell_trades"),
        F.sum(F.when(F.col("side") == "BUY", F.col("total")).otherwise(0)).alias("buy_volume"),
        F.sum(F.when(F.col("side") == "SELL", F.col("total")).otherwise(0)).alias("sell_volume"),
        F.avg("price").alias("avg_price"),
        F.min("price").alias("min_price"),
        F.max("price").alias("max_price"),
        F.countDistinct("user_id").alias("unique_traders"),
        F.sum("fee").alias("total_fees"),
        F.first("price").alias("open_price"),
        F.last("price").alias("close_price"),
        F.current_timestamp().alias("updated_at"),
    )
    .withColumn("total_volume", F.col("buy_volume") + F.col("sell_volume"))
    .withColumn(
        "vwap",
        F.when(F.col("total_trades") != 0, F.col("total_volume") / F.col("total_trades")).otherwise(0),
    )
)

daily_symbol_stats.writeTo("lake.gold.daily_symbol_stats").createOrReplace()
print("gold.daily_symbol_stats written")

# ---------------------------------------------------------------------------
# 3. user_risk_profile
# ---------------------------------------------------------------------------
risk_df = spark.table("lake.silver.risk_metrics")

risk_window = Window.partitionBy("user_id").orderBy(F.col("calculated_at").desc())
risk_latest = (
    risk_df.withColumn("rn", F.row_number().over(risk_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

risk_trend = (
    risk_df.withColumn("calc_date", F.to_date("calculated_at"))
    .groupBy("user_id")
    .agg(
        F.max("calc_date").alias("max_date"),
        F.min("calc_date").alias("min_date"),
        F.first("var_95").alias("first_var"),
        F.last("var_95").alias("last_var"),
    )
    .withColumn("var_trend_7d", F.col("last_var") - F.col("first_var"))
)

user_risk_profile = (
    risk_latest.alias("r")
    .join(risk_trend.alias("t"), F.col("r.user_id") == F.col("t.user_id"), "left")
    .select(
        F.col("r.user_id"),
        F.col("r.portfolio_id"),
        F.col("r.var_95").alias("latest_var_95"),
        F.col("r.expected_shortfall").alias("latest_expected_shortfall"),
        F.col("r.beta").alias("latest_beta"),
        F.col("r.sharpe_ratio").alias("latest_sharpe_ratio"),
        F.col("r.max_drawdown").alias("latest_max_drawdown"),
        F.col("t.var_trend_7d"),
        # Risk score computation
        F.when(F.col("r.var_95") > 1000, 9.0)
        .when(F.col("r.var_95") > 500, 7.0)
        .when(F.col("r.var_95") > 100, 5.0)
        .otherwise(2.0).alias("risk_score"),
        F.when(F.col("r.var_95") > 1000, "HIGH")
        .when(F.col("r.var_95") > 500, "MEDIUM")
        .otherwise("LOW").alias("risk_category"),
        F.col("r.calculated_at").alias("last_calculated_at"),
        F.current_timestamp().alias("updated_at"),
    )
)

user_risk_profile.writeTo("lake.gold.user_risk_profile").createOrReplace()
print("gold.user_risk_profile written")

# ---------------------------------------------------------------------------
# 4. wallet_summary
# ---------------------------------------------------------------------------
wallet_summary = (
    wallets_df.groupBy("user_id", "currency")
    .agg(
        F.first("wallet_id").alias("wallet_id"),
        F.sum("balance").alias("available_balance"),
        F.sum("locked_balance").alias("locked_balance"),
        (F.sum("balance") + F.sum("locked_balance")).alias("total_balance"),
        F.max("updated_at").alias("last_updated"),
    )
)

wallet_summary.writeTo("lake.gold.wallet_summary").createOrReplace()
print("gold.wallet_summary written")

# ---------------------------------------------------------------------------
# 5. top_symbols_by_volume (ranked per day)
# ---------------------------------------------------------------------------
symbol_rank_window = Window.partitionBy("trade_date").orderBy(F.col("total_volume").desc())
top_symbols = (
    daily_symbol_stats.withColumn("trade_date_col", F.col("trade_date"))
    .withColumn("rank_position", F.row_number().over(symbol_rank_window))
    .filter(F.col("rank_position") <= 10)
    .select(
        F.col("trade_date_col").alias("trade_date"),
        F.col("symbol"),
        F.col("rank_position"),
        F.col("total_volume"),
        F.col("total_trades"),
        F.col("avg_price"),
        F.when(
            F.col("open_price") != 0,
            (F.col("close_price") - F.col("open_price")) / F.col("open_price") * 100,
        ).otherwise(0).alias("price_change_pct"),
        F.col("updated_at"),
    )
)

top_symbols.writeTo("lake.gold.top_symbols_by_volume").createOrReplace()
print("gold.top_symbols_by_volume written")

# ---------------------------------------------------------------------------
# 6. hourly_market_summary
# ---------------------------------------------------------------------------
market_df = spark.table("lake.silver.market_data")

hourly_market_summary = (
    market_df.withColumn("hour_ts", F.date_trunc("hour", "event_time"))
    .groupBy("symbol", "hour_ts")
    .agg(
        F.first("price").alias("open_price"),
        F.max("price").alias("high_price"),
        F.min("price").alias("low_price"),
        F.last("price").alias("close_price"),
        F.avg("price").alias("avg_price"),
        F.sum("volume_24h").alias("total_volume"),
        F.count("*").alias("trade_count"),
        F.current_timestamp().alias("updated_at"),
    )
)

hourly_market_summary.writeTo("lake.gold.hourly_market_summary").createOrReplace()
print("gold.hourly_market_summary written")

# ---------------------------------------------------------------------------
# 7. audit_summary
# ---------------------------------------------------------------------------
audit_df = spark.table("lake.silver.audit_log")

audit_summary = (
    audit_df.withColumn("event_date", F.to_date("changed_at"))
    .groupBy("table_name", "operation", "event_date")
    .agg(
        F.count("*").alias("change_count"),
        F.countDistinct("record_id").alias("unique_records"),
        F.current_timestamp().alias("updated_at"),
    )
)

audit_summary.writeTo("lake.gold.audit_summary").createOrReplace()
print("gold.audit_summary written")

spark.stop()
