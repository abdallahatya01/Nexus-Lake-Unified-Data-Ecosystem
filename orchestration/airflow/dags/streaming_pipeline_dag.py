from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

ICEBERG_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1"
)
ICEBERG_CATALOG_CONF = (
    "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
    "--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog "
    "--conf spark.sql.catalog.lake.type=rest "
    "--conf spark.sql.catalog.lake.uri=http://nessie:19120/iceberg "
    "--conf spark.sql.catalog.lake.warehouse=s3://warehouse/ "
    "--conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
    "--conf spark.sql.catalog.lake.s3.endpoint=http://seaweedfs:8333 "
    "--conf spark.sql.catalog.lake.s3.access-key-id=admin "
    "--conf spark.sql.catalog.lake.s3.secret-access-key=password "
    "--conf spark.sql.catalog.lake.s3.path-style-access=true"
)

with DAG(
    dag_id="streaming_pipeline_monitor",
    description="Monitor streaming pipeline status",
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "streaming", "monitoring"],
) as dag:

    # Check streaming producer status
    check_stream_producer = BashOperator(
        task_id="check_stream_producer",
        bash_command="docker ps | grep lakehouse-platform-stream-producer-1 || echo 'Stream producer not running'",
    )

    # Check stream bronze status
    check_stream_bronze = BashOperator(
        task_id="check_stream_bronze",
        bash_command="docker ps | grep lakehouse-platform-stream-bronze-1 || echo 'Stream bronze not running'",
    )

    # Check Kafka topics
    check_kafka_topics = BashOperator(
        task_id="check_kafka_topics",
        bash_command="docker exec lakehouse-platform-kafka-1 /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092",
    )

    # Check data in Bronze layer
    check_bronze_data = BashOperator(
        task_id="check_bronze_data",
        bash_command=(
            "docker exec lakehouse-platform-spark-1 /opt/spark/bin/spark-sql "
            f"--packages {ICEBERG_PACKAGES} "
            f"{ICEBERG_CATALOG_CONF} "
            "-e 'SHOW TABLES IN lake.bronze'"
        ),
    )

    # Pipeline dependencies
    (
        check_stream_producer
        >> check_stream_bronze
        >> check_kafka_topics
        >> check_bronze_data
    )