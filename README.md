# Lakehouse Streaming & Batch Data Platform

Local development starter for PostgreSQL -> Debezium -> Kafka -> Spark -> Iceberg (Nessie catalog), with Airflow, Great Expectations, Cassandra, pgAdmin, Prometheus and Grafana.

## Architecture

- **PostgreSQL 16** - Source OLTP database with 8+ tables, Debezium logical replication
- **pgAdmin 4** - PostgreSQL UI interface (http://localhost:8087)
- **Cassandra 4.1** - High-throughput serving layer for analytics and time-series (port 9042)
- **Kafka 3.7** - Event streaming backbone
- **Kafka UI** - Kafka management UI (http://localhost:8085)
- **Debezium Connect** - CDC from PostgreSQL to Kafka
- **Apicurio** - Schema registry
- **SeaweedFS** - S3-compatible object storage for Iceberg warehouse
- **Project Nessie** - Transactional catalog for Iceberg (http://localhost:19120)
- **Spark 3.5** - Batch and streaming processing (bronze -> silver -> gold -> Cassandra)
- **Airflow** - Orchestration (http://localhost:8088)
- **Great Expectations** - Data quality validation across all layers
- **Prometheus / Grafana** - Monitoring and dashboards

## Local endpoints

- Airflow: http://localhost:8088
- pgAdmin: http://localhost:8087
- Kafka UI: http://localhost:8085
- Debezium Connect: http://localhost:8083
- Apicurio: http://localhost:8081
- Nessie: http://localhost:19120
- Cassandra: localhost:9042
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000

## Start

1. Copy `.env.example` to `.env` and change passwords.
2. From this directory run:
   ```bash
   docker compose --profile infrastructure --profile processing --profile orchestration --profile monitoring up -d --build
   ```
3. Check with `docker compose ps`.
4. Seed Cassandra schema:
   ```bash
   docker exec -it <cassandra_container> cqlsh -f /opt/project/serving/cassandra/schemas/01-lakehouse.cql
   ```
5. Submit the CDC connector:
   - PowerShell: `./scripts/setup/init-platform.ps1`
   - Bash: `bash scripts/setup/init-platform.sh`

## Data layers

### Bronze (raw CDC)
Iceberg tables in `lake.bronze` namespace, populated by the streaming job from Kafka Debezium payloads.

### Silver (typed CDC)
Cleaned, deduplicated Iceberg tables in `lake.silver` namespace:
- users, portfolios, crypto_trades, transactions, market_data, risk_metrics, wallets, audit_log

### Gold (aggregated)
Business-ready aggregates in `lake.gold` namespace:
- user_portfolio_summary
- daily_symbol_stats
- user_risk_profile
- wallet_summary
- top_symbols_by_volume
- hourly_market_summary
- audit_summary

### Cassandra serving
Low-latency tables in `lakehouse` keyspace:
- user_activity, order_book_snapshots, user_holdings, daily_trade_stats, price_alerts

## Spark batch jobs

- `batch/spark/jobs/bronze_to_silver.py` - CDC parse, type, deduplicate to silver
- `batch/spark/jobs/silver_to_gold.py` - Advanced aggregations to gold
- `batch/spark/jobs/gold_to_cassandra.py` - Sync gold to Cassandra serving layer
- `streaming/spark/jobs/crypto_trades_stream.py` - Kafka -> Iceberg bronze streaming

## Data quality (Great Expectations)

- `data_quality/great_expectations/expectations.py` - 20+ tables, 150+ expectations covering Postgres, Iceberg silver/gold, and Cassandra
- `data_quality/great_expectations/validate.py` - Validation runner
- `data_quality/great_expectations/checkpoints/gold_checkpoint.yml` - Gold checkpoint config
- Integrated into Airflow DAG as quality gates between stages

## SQL

- `sql/initialization/01-source.sql` - PostgreSQL 8-table source schema with Debezium publication
- `lakehouse/iceberg/schema.sql` - Iceberg/Nessie silver + gold DDL (15 tables)
- `batch/sql/gold/advanced_queries.sql` - 10 advanced gold-stage analytical queries
- `serving/cassandra/schemas/01-lakehouse.cql` - Cassandra keyspace + 5 tables
- `serving/cassandra/queries/01-analytics.cql` - Cassandra CQL queries

This is a development scaffold, not a production-ready deployment. Validate image compatibility, object-store bucket creation, schema conversion, credentials, security, resource limits and recovery before production.
