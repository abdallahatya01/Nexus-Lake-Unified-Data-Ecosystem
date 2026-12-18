# Lakehouse Streaming & Batch Data Platform

A local development starter demonstrating a modern data lakehouse architecture: **PostgreSQL -> Debezium -> Kafka -> Spark -> Iceberg (Nessie catalog), with Airflow, Great Expectations, Cassandra, pgAdmin, Prometheus and Grafana.**

This platform replicates a real-time financial data pipeline, capturing CDC (Change Data Capture) changes from PostgreSQL, processing them through batch and streaming Spark jobs, and serving them via Iceberg tables and Cassandra for low-latency access.

---

## Architecture Overview

The system consists of 8 logical layers/profiles that can be started via Docker Compose:

| Profile | Components |
|---------|------------|
| **infrastructure** | PostgreSQL, pgAdmin, Cassandra, Kafka, Kafka UI, SeaweedFS, Apicurio Registry |
| **processing** | Debezium Connect, SeaweedFS (S3), Nessie Catalog, Spark (batch + streaming), Airflow |
| **orchestration** | Airflow DAGs for batch pipeline and streaming monitoring |
| **monitoring** | Prometheus + Grafana |
| **streaming** | Spark Structured Streaming (CDC -> Bronze Iceberg) |
| **batch** | Spark jobs (Bronze -> Silver -> Gold -> Cassandra) |
| **data-quality** | Great Expectations validation suites for all layers |
| **serving** | Cassandra for low-latency analytics |

### Component Diagram

```
PostgreSQL (source OLTP)
      |
      v
Debezium Connect (CDC)
      |
      v
    Kafka (topics: pg_financial.public.*)
      |
      v
Spark Structured Streaming -> Iceberg Bronze (lake.bronze)
      |
      v
Spark Batch -> Iceberg Silver (lake.silver)  [cleanse, deduplicate, type]
      |
      v
Spark Batch -> Iceberg Gold (lake.gold)      [aggregations, analytics]
      |
      v
Spark Batch -> Cassandra (lakehouse keyspace) [low-latency serving]
      |
      v
Airflow (orchestration + GE validation gates)
      |
      v
Prometheus + Grafana (monitoring & dashboards)
```

---

## Components in Detail

### PostgreSQL 16
- Source OLTP database with 8 tables: `users`, `portfolios`, `crypto_trades`, `transactions`, `market_data`, `risk_metrics`, `wallets`, `audit_log`
- Debezium logical replication enabled (`wal_level=logical`)
- Initialization SQL located at `sql/initialization/01-source.sql`

### pgAdmin 4
- Web UI at http://localhost:8087
- Credentials: `admin@example.local` / `change_me_local`

### Cassandra 4.1
- Serving layer for low-latency analytics
- Keyspace `lakehouse` with 5 tables:
  - `user_activity` - time-series events per user
  - `order_book_snapshots` - market depth snapshots per symbol
  - `user_holdings` - user portfolio holdings
  - `daily_trade_stats` - daily aggregated stats per symbol
  - `price_alerts` - user-defined price alerts
- CQL schemas at `serving/cassandra/schemas/01-lakehouse.cql`

### Kafka 3.7
- Event streaming backbone
- Topics: `pg_financial.public.users`, `pg_financial.public.portfolios`, etc.
- Kafka UI at http://localhost:8085

### Debezium Connect
- PostgreSQL connector (`financial-postgres-connector`) published to Kafka
- Configuration at `ingestion/cdc/postgres-connector.json`
- Captures all INSERT/UPDATE/DELETE changes

### Apicurio Registry
- Schema Registry at http://localhost:8081
- Stores Avro/JSON schemas for Kafka topics

### SeaweedFS
- S3-compatible object storage at http://localhost:8333
- Stores Iceberg warehouse data (`s3://warehouse/`)
- Used as the underlying storage for Nessie/Iceberg

### Project Nessie (0.107.5)
- Transactional Git-like catalog for Iceberg
- REST API at http://localhost:19120
- Manages table namespaces: `lake.bronze`, `lake.silver`, `lake.gold`

### Spark 3.5
- Both batch and streaming jobs
- Reads Kafka, writes Iceberg tables via Nessie REST catalog
- Configures S3A connector pointing to SeaweedFS

### Airflow (SequentialExecutor)
- DAGs at `orchestration/airflow/dags/`
- **`lakehouse_full_pipeline`** - end-to-end: bronze -> silver -> gold -> cassandra + GE validation
- **`streaming_pipeline_monitor`** - every-5-min status checks
- Great Expectations validation integrated as quality gates

### Great Expectations
- 20+ tables validated with 150+ expectations
- Covers Postgres source, Iceberg silver/gold, and Cassandra
- Expectations defined in `data_quality/great_expectations/expectations.py`
- Checkpoint config at `data_quality/great_expectations/checkpoints/gold_checkpoint.yml`
- Integrated into Airflow DAGs as success/failure gates

### Prometheus + Grafana
- Monitoring at http://localhost:9090 (Prometheus) and http://localhost:3000 (Grafana)
- Prometheus config at `monitoring/prometheus/prometheus.yml`
- Grafana dashboards at `monitoring/grafana/dashboards/`

---

## Data Flow

### 1. CDC Ingestion (Streaming)
1. Debezium connector reads PostgreSQL WAL logs
2. Changes published to Kafka topics (`pg_financial.public.*`)
3. Spark Structured Streaming job (`crypto_trades_stream.py`) reads from Kafka
4. Writes raw Debezium payloads to Iceberg `lake.bronze.{table}_raw`

### 2. Batch: Bronze -> Silver
- Spark job `bronze_to_silver.py` reads from `lake.bronze.*`
- Parses Debezium JSON envelopes (extracts `after`, `op`, `ts_ms`)
- Deduplicates by primary key (keeps latest CDC operation)
- Filters delete operations (`_cdc_operation != "d"`)
- Writes cleaned, typed tables to `lake.silver.*`

### 3. Batch: Silver -> Gold
- Spark job `silver_to_gold.py` reads from `lake.silver.*`
- Creates 7 aggregated gold tables:
  - `user_portfolio_summary` - per-user portfolio metrics
  - `daily_symbol_stats` - per-symbol daily trading stats (VWAP, open/close, volume)
  - `user_risk_profile` - risk metrics (VaR, Sharpe, drawdown, trend)
  - `wallet_summary` - balance summaries per user per currency
  - `top_symbols_by_volume` - top 10 symbols by volume per day with rank
  - `hourly_market_summary` - hourly OHLCV summaries
  - `audit_summary` - change counts per table/operation per date

### 4. Batch: Gold -> Cassandra
- Spark job `gold_to_cassandra.py` reads Gold tables, writes to Cassandra
- Maps: user_activity, order_book_snapshots, user_holdings, daily_trade_stats
- `price_alerts` is an empty template for the alerting service

### 5. Data Quality (Great Expectations)
- Validation runs for each layer (bronze, silver, gold, cassandra)
- Airflow DAGs stop downstream if validation fails
- 150+ expectations covering column sets, nulls, uniqueness, ranges, regex, compound keys

### 6. Monitoring
- Airflow alerts on failure (email)
- Prometheus scrapes metrics from Spark, Cassandra, Kafka
- Grafana dashboards visualize pipeline health, row counts, validation results

---

## Local Development Setup

### Prerequisites
- Docker and Docker Compose (v2+)
- ~3GB RAM available (each service has mem_limit set)

### 1. Configure environment
```bash
cd E:\lakehouse-platform
copy .env.example .env
# Edit .env - change passwords if desired
```

### 2. Start the platform
```bash
# Infrastructure + processing + orchestration + monitoring
docker compose --profile infrastructure --profile processing --profile orchestration --profile monitoring up -d --build
```

**Profiles explained:**
- `infrastructure` - PostgreSQL, pgAdmin, Cassandra, Kafka, SeaweedFS, Nessie, Apicurio
- `processing` - Debezium Connect, Spark, Stream producers
- `orchestration` - Airflow
- `monitoring` - Prometheus + Grafana

### 3. Verify services are running
```bash
docker compose ps
```

### 4. Initialize Debezium connector
```bash
# Bash:
bash scripts/setup/init-platform.sh

# PowerShell:
./scripts/setup/init-platform.ps1
```
This POSTs the connector config to http://localhost:8083/connectors

### 5. Seed initial PostgreSQL data
The stream-producer service will seed data on startup (2-second interval).

### 6. Seed Cassandra schema
```bash
docker exec -it <cassandra_container> cqlsh -f /opt/project/serving/cassandra/schemas/01-lakehouse.cql
```

### 7. Access the UIs
| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8088 | admin / change_me |
| pgAdmin | http://localhost:8087 | admin@example.local / change_me_local |
| Kafka UI | http://localhost:8085 | none |
| Apicurio | http://localhost:8081 | none |
| Nessie | http://localhost:19120 | none |
| Prometheus | http://localhost:9090 | none |
| Grafana | http://localhost:3000 | admin / change_me |

---

## Directory Structure

```
lakehouse/          # Iceberg/Nessie schemas and README
├── iceberg/
│   ├── schema.sql    # Iceberg DDL for silver/gold tables
│   └── README.md     # Iceberg/Nessie config notes
└── ...               # (other layer dirs)

ingestion/          # CDC and data producers
├── cdc/            # Debezium connector config
│   └── postgres-connector.json
├── producers/      # Data generators
│   ├── binance/    # Binance-style producer
│   │   └── producer.py
│   └── stream_financial_data.py  # Main seed producer

batch/              # Spark batch jobs
├── spark/          # Job scripts
│   ├── jobs/
│   │   ├── bronze_to_silver.py
│   │   ├── silver_to_gold.py
│   │   ├── gold_to_cassandra.py
│   │   └── crypto_trades_stream.py
│   └── sql/
│       └── gold/   # Advanced analytical queries
│           └── advanced_queries.sql

data_quality/       # Great Expectations
├── great_expectations/
│   ├── expectations.py   # 150+ expectations
│   ├── validate.py       # Validation runner
│   └── checkpoints/      # GE checkpoint configs

orchestration/      # Airflow
├── airflow/
│   └── dags/
│       ├── batch_pipeline_dag.py
│       └── streaming_pipeline_dag.py

sql/                # Initialization SQL
├── initialization/
│   ├── 01-source.sql     # PostgreSQL schema + Debezium publication
│   └── 02-airflow-db.sql

serving/            # Cassandra serving layer
├── cassandra/
│   ├── schemas/          # CQL schemas
│   └── queries/          # CQL queries

streaming/          # Spark streaming jobs

monitoring/         # Prometheus + Grafana configs
```

---

## Spark Batch Jobs

### 1. `bronze_to_silver.py`
- Reads from `lake.bronze.{table}_raw`
- Parses Debezium envelopes
- Deduplicates by primary key (latest `_cdc_timestamp` wins)
- Filters delete operations
- Writes to `lake.silver.{table}`
- Handles all 8 source tables with specific schemas

### 2. `silver_to_gold.py`
- Reads from `lake.silver.*` tables
- Creates 7 gold aggregation tables
- Computes: portfolio summaries, daily symbol stats, risk profiles, wallet summaries, top symbols, hourly market, audit summaries
- Risk scoring: VaR > 1000 = HIGH, > 500 = MEDIUM, else LOW

### 3. `gold_to_cassandra.py`
- Reads from Iceberg Gold tables
- Writes to 5 Cassandra tables
- `price_alerts` table is a 0-row template for the alerting service

### 4. `crypto_trades_stream.py`
- Spark Structured Streaming from Kafka
- Writes raw Debezium payloads to `lake.bronze.{table}_raw`
- Checkpoint location: `/checkpoints/cdc_bronze`
- Trigger: 5 seconds processing time

---

## Great Expectations Data Quality

The platform validates **35+ tables** across 4 layers with **150+ expectations**:

### Bronze Layer (8 tables)
- Expect: columns match, no nulls on payload/kafka_timestamp, row count >= 1
- Tables: `lake.bronze.{users,portfolios, crypto_trades, transactions, market_data, risk_metrics, wallets, audit_log}_raw`

### Silver Layer (8 tables)
- Expect: common CDC metadata (_processed_at, _source_table, _cdc_operation, _cdc_timestamp)
- Expect: column not-null, uniqueness, regex, value-set validations
- Tables: `lake.silver.*`

### Gold Layer (8 tables)
- Expect: column sets, null checks, range checks, value sets (LOW/MEDIUM/HIGH)
- Expect: compound unique constraints
- Tables: `lake.gold.*`

### Cassandra Layer (5 tables)
- Expect: column matches, null checks, regex on event_date, currency format
- Tables: `cassandra.lakehouse.*`

Every table also gets a `expect_table_row_count_to_be_between` expectation (min=0 or min=1).

Validation runner: `python validate.py --layer bronze|silver|gold|cassandra|all`

---

## SQL Schemas

### PostgreSQL Source (sql/initialization/01-source.sql)
- 8 tables with primary keys, foreign keys, indexes
- Debezium publication `dbz_publication` covers all tables
- Indexes for CDC queries: `idx_crypto_trades_user_id`, `idx_crypto_trades_symbol`, `idx_crypto_trades_event_time`, etc.

### Iceberg/Nessie Schema (lakehouse/iceberg/schema.sql)
- 15 Iceberg tables across silver (8) and gold (7) namespaces
- Partitioned tables with bucketed primary keys
- Format version 2, with `_cdc_operation`, `_cdc_timestamp`, `_source_table`, `_processed_at` audit columns

### Cassandra (serving/cassandra/schemas/01-lakehouse.cql)
- 5 tables in `lakehouse` keyspace
- Compound primary keys with partition + clustering columns
- SimpleStrategy replication (factor 1) for local dev

### Advanced SQL Queries (batch/sql/gold/advanced_queries.sql)
- 10 analytical queries covering:
  - Top users by portfolio value
  - Daily symbol performance
  - Risk trend analysis
  - Wallet balances
  - Hourly volatility
  - Audit activity heatmap
  - Volume-to-balance ratio
  - Symbol correlation
  - Risk distribution
  - Recent 24h trade activity

---

## Airflow Orchestration

### DAG: `lakehouse_full_pipeline`
```
ge_validate_bronze -> bronze_to_silver -> ge_validate_silver -> silver_to_gold -> ge_validate_gold -> sync_to_cassandra -> ge_validate_cassandra
```
- Each stage runs a Spark job
- Great Expectations validation runs as a gate before each downstream stage
- On failure, Airflow emails the team (configured in default_args)

### DAG: `streaming_pipeline_monitor`
```
check_stream_producer -> check_stream_bronze -> check_kafka_topics -> check_bronze_data
```
- Runs every 5 minutes (`*/5 * * * *`)
- Verifies: stream producer running, stream bronze process, Kafka topics exist, data in bronze layer

---

## Monitoring & Dashboards

### Prometheus
- Scrapes at 15s intervals
- Exposes JMX metrics from Cassandra, Kafka
- Spark metrics available via /metrics endpoint

### Grafana
- Default dashboards provisioned from `monitoring/grafana/dashboards/`
- Admin: admin / change_me
- Includes: pipeline health, row counts, validation results, latency metrics

---

## Environment Configuration (.env)

```env
# PostgreSQL
POSTGRES_USER=platform
POSTGRES_PASSWORD=change_me_local
POSTGRES_DB=financial_db

# Airflow
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=change_me

# Grafana
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=change_me

# Debezium / Kafka
# (set by Docker Compose internally)

# Spark/Iceberg/IoT
ICEBERG_REST_URI=http://nessie:19120/iceberg
ICEBERG_WAREHOUSE=s3://warehouse
S3_ENDPOINT=http://seaweedfs:8333
S3_ACCESS_KEY=admin
S3_SECRET_KEY=password

# Cassandra
CASSANDRA_HOST=cassandra
CASSANDRA_PORT=9042

# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:29092

# Streaming
INTERVAL_SECONDS=2  # how often the producer emits a batch
```

---

## Production Considerations

⚠️ **This is a development scaffold, not production-ready.**

Before migrating to production, validate:
- Image compatibility across OS/arch
- Object-store bucket creation (SeaweedFS persistent volume)
- Schema conversion (Nessie catalog migration)
- Credential management (Vault, KMS)
- Resource limits (CPU/Memory per service)
- Recovery procedures (snapshot/restore Nessie, Iceberg compaction)
- Debezium connector tuning (slot retention, max.batch.size)
- Cassandra replication strategy (SimpleStrategy -> NetworkTopologyStrategy)
- Security (TLS, authentication, authorization)
- S3-compatible storage durability and lifecycle
- Great Expectations suite version compatibility
- Airflow executor (Celery/Kubernetes for distributed)
- Monitoring alerting thresholds

---

## Key Tables Reference

### Silver Tables (typed, deduped CDC)
| Table | Description |
|-------|-------------|
| `lake.silver.users` | User records with CDC metadata |
| `lake.silver.portfolios` | User portfolios with risk tolerance |
| `lake.silver.crypto_trades` | Individual trade events |
| `lake.silver.transactions` | Financial transactions |
| `lake.silver.market_data` | Symbol price snapshots |
| `lake.silver.risk_metrics` | Per-user risk calculations |
| `lake.silver.wallets` | User wallet balances |
| `lake.silver.audit_log` | Change audit trail |

### Gold Tables (aggregated analytics)
| Table | Key Metrics |
|-------|------------|
| `lake.gold.user_portfolio_summary` | total_trades, total_volume, total_fees, net_position, risk_profile |
| `lake.gold.daily_symbol_stats` | total_trades, buy/sell volumes, VWAP, open/close, unique_traders |
| `lake.gold.user_risk_profile` | VaR, Sharpe, drawdown, risk_category (LOW/MEDIUM/HIGH) |
| `lake.gold.wallet_summary` | available/locked/total balance per user/currency |
| `lake.gold.top_symbols_by_volume` | top-10 symbols by volume per day |
| `lake.gold.hourly_market_summary` | OHLCV per symbol per hour |
| `lake.gold.audit_summary` | change counts per table/operation per date |

### Cassandra Serving Tables
| Table | Query Pattern |
|-------|--------------|
| `user_activity` | Get all events for a user in a date range |
| `order_book_snapshots` | Get latest snapshots for a symbol |
| `user_holdings` | Get a user's holdings per symbol |
| `daily_trade_stats` | Get daily stats for a symbol |
| `price_alerts` | User-managed price alert state |

---