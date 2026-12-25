# Nexus Lake | Unified Data Ecosystem

Nexus Lake is a local reference platform for change-data capture, event streaming, lakehouse processing, and analytical serving. It demonstrates how operational data can move from PostgreSQL through Kafka into Iceberg tables, with schema management, batch transformations, data-quality checks, and optional orchestration and monitoring.

The project is designed to run with Docker Compose and uses open-source components including Apache Kafka, Debezium, Avro, Apicurio Registry, Apache Spark, Apache Iceberg, Project Nessie, SeaweedFS, and Apache Cassandra.

## Architecture Overview

The platform is organized into Docker Compose profiles:

| Profile | Components |
|---|---|
| `infrastructure` | PostgreSQL, pgAdmin, Cassandra, Kafka, Kafka UI, Debezium Connect, Apicurio Registry |
| `processing` | SeaweedFS, Project Nessie, Spark, sample data producer |
| `orchestration` | Airflow |
| `monitoring` | Prometheus, Grafana, Kafka exporter, StatsD exporter, cAdvisor |

SeaweedFS is also assigned to the `infrastructure` profile so it can be used as S3-compatible storage independently.

### Component Diagram

```text
PostgreSQL
    | WAL / CDC
    v
Debezium Kafka Connect -------- Avro schemas --------> Apicurio Registry
    | Avro records
    v
Apache Kafka
    |
    v
Spark Structured Streaming -- decode Avro --> Iceberg Bronze
                                                  |
                                                  v
                                         Spark batch jobs
                                           /          \
                                      Iceberg       Cassandra
                                    Silver / Gold    serving

Airflow coordinates batch and validation workflows.
Great Expectations validates data across the platform layers.
Prometheus and Grafana provide optional monitoring.
```

### Technology Stack

| Area | Technology |
|---|---|
| Operational database | PostgreSQL 16 |
| CDC | Debezium Connect 2.7 |
| Event streaming | Apache Kafka 3.7 |
| Serialization and schemas | Apache Avro, Apicurio Registry 2.6.5 |
| Stream and batch processing | Apache Spark 3.5.1 |
| Lakehouse tables | Apache Iceberg 1.6.1 |
| Catalog | Project Nessie 0.107.5 |
| Object storage | SeaweedFS S3 API |
| Analytical serving | Apache Cassandra 4.1 |
| Orchestration and quality | Apache Airflow, Great Expectations |
| Observability | Prometheus, Grafana, Kafka UI |

## Components in Detail

### PostgreSQL

- Source database for the financial-data example.
- Logical replication is enabled for Debezium.
- Source schema and publication are initialized from `sql/initialization/01-source.sql`.
- Source tables: `users`, `portfolios`, `crypto_trades`, `transactions`, `market_data`, `risk_metrics`, `wallets`, and `audit_log`.

### Debezium, Kafka, and Avro

- Debezium's PostgreSQL connector captures inserts, updates, and deletes from the PostgreSQL WAL.
- Kafka Connect publishes records to `pg_financial.public.*` topics.
- The connector uses Apicurio's Avro key and value converters, with automatic schema registration.
- Avro records use Confluent-compatible schema-ID framing. The Spark consumer resolves each global ID through the Apicurio Registry API, accepts both direct schema JSON and `content`-wrapped responses, and loads referenced named schemas used by Debezium.
- Connector configuration is in `ingestion/cdc/postgres-connector.json`.
- The Connect container enables its bundled converters with `ENABLE_APICURIO_CONVERTERS=true`.

### Apicurio Registry

- Registry UI/API: `http://localhost:8081`.
- Internal Compose endpoint: `http://apicurio:8080/apis/registry/v2`.
- Stores the Avro schemas used by Debezium records.
- The configured `apicurio-registry-mem` image uses in-memory storage; see [Development Notes](#development-notes) before retaining Kafka data across registry restarts.

### Spark and Iceberg

- Spark Structured Streaming reads Kafka records, decodes Avro keys and values, and writes Debezium envelopes to Iceberg Bronze tables.
- Spark batch jobs transform Bronze data into typed Silver tables and aggregated Gold tables.
- Iceberg table metadata is managed by Project Nessie.
- SeaweedFS provides S3-compatible object storage for the Iceberg warehouse.

### Cassandra

- Serving layer for selected analytical results.
- CQL schemas are in `serving/cassandra/schemas/01-lakehouse.cql`.
- The local keyspace defines `user_activity`, `order_book_snapshots`, `user_holdings`, `daily_trade_stats`, and `price_alerts`.

### Airflow and Great Expectations

- Airflow DAGs are in `orchestration/airflow/dags/`.
- The batch pipeline coordinates Bronze, Silver, and Gold processing, validation, and Cassandra synchronization.
- `iceberg_table_maintenance` runs daily at 03:15 UTC and can also be triggered manually. It creates one task per Iceberg table, with bounded retries and per-table task concurrency.
- `lakehouse/iceberg/maintenance_policies.json` defines each layer's compaction target, minimum input files, snapshot retention, orphan-file safety age, and minimum retained snapshots. The maintenance job retries recognized Iceberg commit conflicts, including stale snapshot-history and manifest-validation conflicts; each retry invokes the procedure again to plan against the latest table state.
- Orphan files and expired snapshots are retained for at least 14 days in Bronze and Silver and 30 days in Gold. Tables not yet created are explicitly skipped. Maintenance does not change streaming or batch writers.
- Maintenance operation, duration, conflict-retry, and Airflow task metrics are sent to the existing StatsD exporter and are available in the provisioned **Iceberg Maintenance** Grafana dashboard when the monitoring profile is running.
- Bronze Great Expectations validation is fail-fast: if required Bronze inputs are missing or validation fails, downstream batch transformations do not run.
- Great Expectations suites and the validation runner are in `data_quality/great_expectations/`.
- These services are separate from the core CDC-to-Iceberg startup command.

## Data Flow

### 1. CDC Ingestion

1. The sample producer writes financial events to PostgreSQL.
2. Debezium captures changes from the PostgreSQL WAL.
3. Apicurio's Avro converters register key and value schemas and serialize the Kafka records.
4. Kafka stores the records in topics such as `pg_financial.public.crypto_trades`.

### 2. Streaming: Kafka to Iceberg Bronze

1. `streaming/spark/jobs/crypto_trades_stream.py` consumes the CDC topics.
2. `streaming/spark/jobs/apicurio_avro.py` resolves Avro schema IDs from Apicurio and decodes each record.
3. The streaming job writes the decoded Debezium envelope to `lake.bronze.<table>_raw`.
4. The stream checkpoint is stored under `/checkpoints/cdc_bronze`.

The consumer also accepts legacy JSON messages so retained topics can be read during a local conversion from JSON to Avro.

### 3. Batch: Bronze to Silver

`batch/spark/jobs/bronze_to_silver.py` parses Debezium envelopes, extracts row data and CDC metadata, deduplicates records by source key, and writes typed tables to `lake.silver.*`.

### 4. Batch: Silver to Gold

`batch/spark/jobs/silver_to_gold.py` builds aggregate tables for portfolio summaries, daily symbol statistics, risk profiles, wallet balances, top symbols by volume, hourly market summaries, and audit activity.

### 5. Serving and Data Quality

`batch/spark/jobs/gold_to_cassandra.py` publishes selected Gold results to Cassandra. Great Expectations suites validate the Bronze, Silver, Gold, and Cassandra layers; Airflow can coordinate these checks with the batch jobs.

## Local Development Setup

### Prerequisites

- Docker Desktop or Docker Engine with Docker Compose v2.
- At least 3 GB of memory available to Docker; more is recommended when running every service.
- Python 3 for the Bash connector setup script and local unit tests.

### 1. Configure the environment

From the repository root, create a local `.env` file if one does not already exist. Change the sample passwords before exposing services beyond your machine.

PowerShell:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Bash:

```bash
[ -f .env ] || cp .env.example .env
```

### 2. Start the core data path

```bash
docker compose --profile infrastructure --profile processing up -d --build
```

This starts the core services required for PostgreSQL CDC, Kafka, Avro schema registration, Spark streaming, and Iceberg storage. The sample producer starts with the processing profile.

### 3. Create or update the Debezium connector

PowerShell:

```powershell
./scripts/setup/init-platform.ps1
```

Bash:

```bash
bash scripts/setup/init-platform.sh
```

The scripts create the connector when it is absent, or update its configuration when it already exists.

### 4. Check service and connector status

```bash
docker compose --profile infrastructure --profile processing ps
```

The Kafka Connect status endpoint is:

```text
http://localhost:8083/connectors/financial-postgres-connector/status
```

Apicurio schemas can be listed from:

```text
http://localhost:8081/apis/registry/v2/search/artifacts
```

### 5. Initialize the Cassandra schema

After Cassandra is healthy, run:

```bash
docker compose --profile infrastructure --profile processing exec -T cassandra cqlsh -f /opt/project/serving/cassandra/schemas/01-lakehouse.cql
```

### 6. Access local services

| Service | Endpoint | Notes |
|---|---|---|
| Kafka UI | `http://localhost:8085` | Inspect Kafka topics and records |
| Kafka Connect | `http://localhost:8083` | Connector REST API |
| Apicurio Registry | `http://localhost:8081` | Schema Registry API |
| pgAdmin | `http://localhost:8087` | Default local login: `admin@example.local` / `change_me_local` |
| PostgreSQL | `localhost:5432` | Source database |
| Cassandra | `localhost:9042` | Serving database |
| Nessie | `http://localhost:19120` | Iceberg catalog API |
| SeaweedFS | `http://localhost:8333` | S3-compatible API |
| Airflow | `http://localhost:8088` | DAG UI; orchestration profile |

Airflow, Prometheus, and Grafana are defined in the optional `orchestration` and `monitoring` Compose profiles. The core startup does not require these profiles.

To start the optional orchestration and monitoring services alongside the data platform:

```bash
docker compose --profile infrastructure --profile processing --profile orchestration --profile monitoring up -d --build
```

The maintenance DAG runs on its daily schedule after Airflow is available; select `iceberg_table_maintenance` in the Airflow UI to trigger a manual run. Run the local automated tests with `python -m pytest`.

The Airflow webserver is configured with one worker and longer master/worker timeouts for local resource limits. If you change these settings after the container is already running, recreate the Airflow service to apply them:

```bash
docker compose --profile orchestration up -d --no-deps --force-recreate airflow
```

This restarts the Airflow service briefly but does not edit DAG files or change their schedules. To avoid interrupting a task, wait for active DAG runs to finish before recreating the service.

## Spark Jobs

| Job | Purpose |
|---|---|
| `streaming/spark/jobs/crypto_trades_stream.py` | Decode Kafka Avro records and write CDC envelopes to Iceberg Bronze |
| `streaming/spark/jobs/apicurio_avro.py` | Resolve registry global IDs and decode Confluent-framed Avro |
| `batch/spark/jobs/bronze_to_silver.py` | Parse CDC envelopes, deduplicate, and write typed Silver tables |
| `batch/spark/jobs/silver_to_gold.py` | Build Gold analytical aggregates |
| `batch/spark/jobs/gold_to_cassandra.py` | Write selected Gold datasets to Cassandra |
| `lakehouse/iceberg/maintenance.py` | Compact files, expire snapshots, remove orphan files, and rewrite manifests |

## Data Quality

Great Expectations suites and validation code are in `data_quality/great_expectations/`.

The validation layers cover:

- Bronze CDC payload structure and required metadata.
- Silver table columns, nullability, uniqueness, and value constraints.
- Gold aggregate table structure and expected ranges.
- Cassandra serving table schemas and values.

Run the validation runner from its directory with:

```bash
cd data_quality/great_expectations
python validate.py --layer bronze
```

Supported layer values are `bronze`, `silver`, `gold`, `cassandra`, and `all`.

## Table and SQL Reference

### Silver tables

Silver tables contain typed source records and CDC metadata:

| Table | Contents |
|---|---|
| `lake.silver.users` | User records |
| `lake.silver.portfolios` | User portfolios and risk preferences |
| `lake.silver.crypto_trades` | Individual trade events |
| `lake.silver.transactions` | Financial transactions |
| `lake.silver.market_data` | Symbol price snapshots |
| `lake.silver.risk_metrics` | Portfolio and user risk measures |
| `lake.silver.wallets` | Wallet balances |
| `lake.silver.audit_log` | Source change audit records |

### Gold tables

Gold tables provide aggregates for analytics and serving:

| Table | Contents |
|---|---|
| `lake.gold.user_portfolio_summary` | Per-user portfolio and trading metrics |
| `lake.gold.daily_symbol_stats` | Daily trade volume and price statistics by symbol |
| `lake.gold.user_risk_profile` | Risk measures and risk category |
| `lake.gold.wallet_summary` | Balances grouped by user and currency |
| `lake.gold.top_symbols_by_volume` | Highest-volume symbols by day |
| `lake.gold.hourly_market_summary` | Hourly market OHLCV summaries |
| `lake.gold.audit_summary` | Change counts by source table and operation |

### Cassandra serving tables

The `lakehouse` keyspace defines `user_activity`, `order_book_snapshots`, `user_holdings`, `daily_trade_stats`, and `price_alerts`. CQL definitions are in `serving/cassandra/schemas/01-lakehouse.cql`.

### SQL and schema files

- `sql/initialization/01-source.sql` defines the PostgreSQL source schema and Debezium publication.
- `sql/initialization/02-airflow-db.sql` initializes the Airflow database.
- `lakehouse/iceberg/schema.sql` contains Iceberg table definitions for the Silver and Gold layers.
- `batch/sql/gold/advanced_queries.sql` contains example analytical queries over Gold data.

## Orchestration and Monitoring

The Airflow DAGs are:

- `lakehouse_full_pipeline`: coordinates Bronze validation, Bronze-to-Silver, Silver validation, Silver-to-Gold, Gold validation, Cassandra synchronization, and Cassandra validation.
- `streaming_pipeline_monitor`: checks the streaming producer, Bronze stream, Kafka topics, and Bronze data.
- `iceberg_table_maintenance`: runs per-table compaction, snapshot expiration, orphan-file cleanup, and manifest optimization across Bronze, Silver, and Gold, using layer policies, Nessie reference safeguards, and bounded conflict retries.

Maintenance policies and operational details are in `lakehouse/iceberg/README.md`. Monitoring configuration is under `monitoring/`. Prometheus, Grafana, and exporter services are defined in the Compose monitoring profile. The optional orchestration and monitoring profiles are separate from the core data path and may require image or dependency updates for a given environment.

## Repository Layout

```text
ingestion/       CDC connector configuration and sample producers
streaming/       Spark Structured Streaming and Avro decoding
batch/           Bronze-to-Silver, Silver-to-Gold, and Cassandra jobs
lakehouse/       Iceberg schemas and catalog notes
serving/         Cassandra schemas and queries
sql/             PostgreSQL and Airflow initialization SQL
orchestration/   Airflow DAGs
data_quality/    Great Expectations suites and validation runner
monitoring/      Prometheus and Grafana configuration
docker/          Container image definitions
tests/           Unit tests
```

## Tests

Install the Python dependencies and run the unit tests:

```bash
python -m pip install -r requirements.txt
python -m pip install fastavro==1.9.7
python -m pytest -q tests/unit
```

The Spark image installs the same pinned `fastavro` version for executor-side decoding.

## Environment Configuration

`.env.example` provides local defaults for:

| Variable group | Settings |
|---|---|
| PostgreSQL | `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` |
| Airflow | `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` |
| Grafana | `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` |

Kafka, Spark, Cassandra, Iceberg, and SeaweedFS connection settings are supplied by Docker Compose. Use a local `.env` file for overrides, and do not commit credentials.

## Development Notes

- The default Apicurio image uses in-memory storage. Its schemas do not survive registry container recreation. Use a persistent Apicurio backend when retaining Kafka data across registry restarts.
- The Compose configuration uses local development defaults and does not provide production-grade authentication, authorization, TLS, or secret management.
- Stop the core stack with `docker compose --profile infrastructure --profile processing down`. Named volumes are preserved; do not add `-v` unless you intend to remove the local data.

## Production Considerations

This repository is a local development reference, not a production deployment. Before adapting it for production:

- Use persistent, backed-up storage for Apicurio, Kafka, PostgreSQL, Cassandra, and Iceberg objects.
- Configure authentication, authorization, TLS, and secret management.
- Review Kafka topic retention and Debezium replication-slot monitoring.
- Select an appropriate Cassandra replication strategy and operational topology.
- Validate resource limits, recovery procedures, and monitoring alerts.
