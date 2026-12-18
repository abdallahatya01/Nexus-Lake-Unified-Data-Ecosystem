# Nexus Lake | Unified Data Ecosystem

A local reference platform for change-data capture, event streaming, lakehouse processing, and analytical serving. It combines PostgreSQL, Debezium, Kafka, Avro, Apicurio Registry, Spark Structured Streaming, Apache Iceberg, Project Nessie, and Cassandra in a Docker Compose environment.

The project demonstrates a practical data path from operational records to query-ready lakehouse and serving layers, with batch orchestration, data-quality checks, and monitoring components available in the repository.

## Architecture

```text
PostgreSQL
    | WAL / CDC
    v
Debezium Kafka Connect ---- Avro schemas ----> Apicurio Registry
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
                                      Silver/Gold    Cassandra

Airflow coordinates batch and validation workflows.
Great Expectations validates data across the platform layers.
Prometheus and Grafana provide optional monitoring.
```

Debezium uses Apicurio's Avro converters to register record-key and record-value schemas and publish schema-ID-framed Avro messages. The Spark streaming job resolves global schema IDs through Apicurio and decodes each record before writing the Bronze payload. It also accepts existing JSON messages, which helps when upgrading a local environment with retained Kafka data.

## Technology stack

| Area | Components |
|---|---|
| Operational data and CDC | PostgreSQL 16, Debezium Connect 2.7 |
| Event streaming and serialization | Apache Kafka 3.7, Apache Avro, Apicurio Registry 2.6.5 |
| Stream and batch processing | Apache Spark 3.5.1, Structured Streaming |
| Lakehouse tables and catalog | Apache Iceberg 1.6.1, Project Nessie 0.107.5 |
| Object storage | SeaweedFS with its S3-compatible API |
| Serving | Apache Cassandra 4.1 |
| Orchestration and quality | Apache Airflow 2.10.3, Great Expectations |
| Observability | Prometheus, Grafana, Kafka UI |

## Data flow

1. The sample producer writes financial events to PostgreSQL.
2. Debezium captures inserts, updates, and deletes from the PostgreSQL WAL.
3. Kafka Connect serializes record keys and values as Avro and registers their schemas in Apicurio.
4. Kafka stores the CDC streams in `pg_financial.public.*` topics.
5. Spark Structured Streaming resolves the Avro schema IDs, decodes records, and writes raw Debezium envelopes to Iceberg Bronze tables.
6. Spark batch jobs transform Bronze data into typed Silver tables and aggregated Gold tables.
7. The Gold-to-Cassandra job publishes selected results for low-latency serving.
8. Airflow DAGs coordinate batch processing and data-quality checks when the orchestration profile is enabled.

The PostgreSQL source includes `users`, `portfolios`, `crypto_trades`, `transactions`, `market_data`, `risk_metrics`, `wallets`, and `audit_log`.

## Quick start

### Requirements

- Docker Desktop or Docker Engine with Docker Compose v2
- At least 3 GB of memory available to Docker; more is recommended when running every service
- Python 3 for the Bash connector setup script and local unit tests

### Start the core data path

From the repository root, copy `.env.example` to `.env` if you do not already have a local environment file. Change the sample passwords before exposing any services beyond your machine.

PowerShell:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile infrastructure --profile processing up -d --build
./scripts/setup/init-platform.ps1
```

Bash:

```bash
[ -f .env ] || cp .env.example .env
docker compose --profile infrastructure --profile processing up -d --build
bash scripts/setup/init-platform.sh
```

The setup script creates the Debezium connector or updates its existing configuration. The producer starts with the processing profile and supplies sample data. Check service status with:

```bash
docker compose --profile infrastructure --profile processing ps
```

Check the connector status:

```text
http://localhost:8083/connectors/financial-postgres-connector/status
```

The `orchestration` and `monitoring` profiles are optional and are not required for the core CDC-to-Iceberg path. Their services and configuration are defined in `docker-compose.yml`.

### Local endpoints

| Service | Endpoint | Notes |
|---|---|---|
| Kafka UI | `http://localhost:8085` | Inspect Kafka topics and records |
| Kafka Connect REST API | `http://localhost:8083` | Connector configuration and status |
| Apicurio Registry | `http://localhost:8081` | Schema Registry API |
| pgAdmin | `http://localhost:8087` | Local PostgreSQL administration |
| PostgreSQL | `localhost:5432` | Source database |
| Cassandra | `localhost:9042` | Serving database |
| Nessie | `http://localhost:19120` | Iceberg catalog API |
| SeaweedFS S3 API | `http://localhost:8333` | Iceberg object storage |

Local development credentials and connection settings are supplied through `.env.example` and `docker-compose.yml`. Replace sample credentials before using the services outside a local development environment.

## Lakehouse processing

The streaming job writes raw CDC payloads to `lake.bronze.<table>_raw`. The batch jobs under `batch/spark/jobs/` provide the following stages:

- `bronze_to_silver.py` parses Debezium envelopes, deduplicates by source primary key, and writes typed Silver tables.
- `silver_to_gold.py` builds Gold aggregations for portfolios, trades, market activity, wallets, risk metrics, and audit events.
- `gold_to_cassandra.py` writes selected Gold datasets to Cassandra serving tables.

The Iceberg catalog is backed by Nessie, while table data is stored in SeaweedFS. Great Expectations suites and Airflow DAGs are under `data_quality/` and `orchestration/`.

## Repository layout

```text
ingestion/       CDC connector configuration and sample producers
streaming/       Spark Structured Streaming jobs and Avro decoding
batch/           Bronze-to-Silver, Silver-to-Gold, and Cassandra jobs
lakehouse/       Iceberg schemas and catalog notes
serving/         Cassandra schemas and queries
orchestration/   Airflow DAGs
data_quality/    Great Expectations suites and validation runner
monitoring/      Prometheus and Grafana configuration
docker/          Service image definitions
tests/           Unit tests
```

## Tests

Install the Python dependencies and run the unit tests:

```bash
python -m pip install -r requirements.txt
python -m pip install fastavro==1.9.7
python -m pytest -q tests/unit
```

The Spark image installs the same pinned `fastavro` version for executor-side Avro decoding.

## Development notes

- The default Apicurio image uses in-memory storage. Its schema catalog is ephemeral and is intended for local development; use a persistent registry backend when retaining Kafka data across registry restarts.
- The Compose configuration uses local development defaults. It does not provide production-grade authentication, authorization, TLS, or secret management.
- Stop the local stack with `docker compose --profile infrastructure --profile processing down`. This preserves named volumes; do not add `-v` unless you intend to remove the local data.
