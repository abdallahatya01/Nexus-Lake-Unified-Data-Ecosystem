"""Stream all Debezium CDC topics from Kafka into Iceberg bronze tables."""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType

from apicurio_avro import decode_avro_to_json

TABLES = [
    "users",
    "portfolios",
    "crypto_trades",
    "transactions",
    "market_data",
    "risk_metrics",
    "wallets",
    "audit_log",
]

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "http://nessie:19120/iceberg")
KAFKA_TOPICS = os.getenv(
    "KAFKA_TOPICS", ",".join(f"pg_financial.public.{table}" for table in TABLES)
)
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "/checkpoints/cdc_bronze")
APICURIO_REGISTRY_URL = os.getenv(
    "APICURIO_REGISTRY_URL", "http://apicurio:8080/apis/registry/v2"
)

spark = (
    SparkSession.builder.appName("cdc-to-iceberg-bronze")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "rest")
    .config("spark.sql.catalog.lake.uri", ICEBERG_REST_URI)
    .config("spark.sql.catalog.lake.warehouse", os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse"))
    .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lake.s3.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"))
    .config("spark.sql.catalog.lake.s3.access-key-id", os.getenv("S3_ACCESS_KEY", "admin"))
    .config("spark.sql.catalog.lake.s3.secret-access-key", os.getenv("S3_SECRET_KEY", "password"))
    .config("spark.sql.catalog.lake.s3.path-style-access", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPICS)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

decode_avro = F.udf(decode_avro_to_json, StringType())

bronze = raw.select(
    decode_avro(F.col("key"), F.lit(APICURIO_REGISTRY_URL)).alias("message_key"),
    decode_avro(F.col("value"), F.lit(APICURIO_REGISTRY_URL)).alias("payload"),
    F.col("topic"),
    F.col("timestamp").alias("kafka_timestamp"),
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")


def write_batch(batch_df, batch_id):
    if batch_df.limit(1).count() == 0:
        return

    topics = [row.topic for row in batch_df.select("topic").distinct().collect()]
    for topic in topics:
        table_name = topic.rsplit(".", 1)[-1]
        bronze_table = f"lake.bronze.{table_name}_raw"
        rows = batch_df.filter(F.col("topic") == topic).drop("topic")
        if not spark.catalog.tableExists(bronze_table):
            rows.writeTo(bronze_table).using("iceberg").create()
        else:
            rows.writeTo(bronze_table).append()
        print(f"batch {batch_id}: wrote {rows.count()} rows to {bronze_table}", flush=True)


query = (
    bronze.writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime="5 seconds")
    .start()
)
query.awaitTermination()
