# Architecture
Sources (Binance producer/PostgreSQL) -> PostgreSQL WAL -> Debezium -> Kafka -> Spark Structured Streaming -> Iceberg Bronze.
Airflow schedules finite Spark batch transformations and data-quality checks. Iceberg stores tables on S3-compatible SeaweedFS. Trino is the SQL serving/query layer. Prometheus and Grafana provide monitoring. Apicurio is provisioned as a schema-registry integration point; the current connector uses JSON converters until Avro wiring is configured.
