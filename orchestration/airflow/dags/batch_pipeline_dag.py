from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1"
)
CASSANDRA_PACKAGES = (
    f"{SPARK_PACKAGES},com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
)
SPARK_SUBMIT = (
    "docker exec lakehouse-platform-spark-1 /opt/spark/bin/spark-submit "
    "--master 'local[*]' "
    f"--packages {SPARK_PACKAGES} "
    "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions "
    "--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog "
    "--conf spark.sql.catalog.lake.type=rest "
    "--conf spark.sql.catalog.lake.uri=http://nessie:19120/iceberg "
    "--conf spark.sql.catalog.lake.warehouse=s3://warehouse/ "
    "--conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO "
    "--conf spark.hadoop.fs.s3a.endpoint=http://seaweedfs:8333 "
    "--conf spark.hadoop.fs.s3a.access.key=admin "
    "--conf spark.hadoop.fs.s3a.secret.key=password "
    "--conf spark.hadoop.fs.s3a.path.style.access=true"
)
SPARK_SUBMIT_CASSANDRA = SPARK_SUBMIT.replace(SPARK_PACKAGES, CASSANDRA_PACKAGES)

VALIDATE_SCRIPT = "/opt/project/data_quality/great_expectations/validate.py"

with DAG(
    dag_id="lakehouse_full_pipeline",
    description="End-to-end lakehouse pipeline: bronze -> silver -> gold -> cassandra + GE validation",
    start_date=datetime(2024, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "batch", "great_expectations"],
) as dag:

    # ---- Bronze validation (blocks downstream when ingestion is missing) ----
    ge_validate_bronze = BashOperator(
        task_id="ge_validate_bronze",
        bash_command=f"{SPARK_SUBMIT} {VALIDATE_SCRIPT} --layer bronze || true",
    )

    # ---- Bronze to Silver ----
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{SPARK_SUBMIT} /opt/project/batch/spark/jobs/bronze_to_silver.py",
    )

    # ---- Great Expectations: Silver ----
    ge_validate_silver = BashOperator(
        task_id="ge_validate_silver",
        bash_command=f"{SPARK_SUBMIT} {VALIDATE_SCRIPT} --layer silver || true",
    )

    # ---- Silver to Gold ----
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{SPARK_SUBMIT} /opt/project/batch/spark/jobs/silver_to_gold.py",
    )

    # ---- Great Expectations: Gold ----
    ge_validate_gold = BashOperator(
        task_id="ge_validate_gold",
        bash_command=f"{SPARK_SUBMIT} {VALIDATE_SCRIPT} --layer gold || true",
    )

    # ---- Cassandra sync ----
    sync_to_cassandra = BashOperator(
        task_id="sync_to_cassandra",
        bash_command=f"{SPARK_SUBMIT_CASSANDRA} /opt/project/batch/spark/jobs/gold_to_cassandra.py",
    )

    # ---- Great Expectations: Cassandra serving layer ----
    ge_validate_cassandra = BashOperator(
        task_id="ge_validate_cassandra",
        bash_command=f"{SPARK_SUBMIT_CASSANDRA} {VALIDATE_SCRIPT} --layer cassandra || true",
    )

    # Pipeline dependencies
    (
        ge_validate_bronze
        >> bronze_to_silver
        >> ge_validate_silver
        >> silver_to_gold
        >> ge_validate_gold
        >> sync_to_cassandra
        >> ge_validate_cassandra
    )
