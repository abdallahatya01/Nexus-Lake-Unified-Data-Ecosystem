-- Lakehouse schema definitions (Iceberg tables via Nessie REST catalog)
-- These are created by Spark batch jobs using the Nessie REST catalog.

-- SILVER LAYER --

CREATE NAMESPACE IF NOT EXISTS lake.silver;

CREATE TABLE IF NOT EXISTS lake.silver.users (
  user_id BIGINT,
  email STRING,
  full_name STRING,
  country_code STRING,
  kyc_status STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  _source_table STRING,
  _cdc_operation STRING,
  _cdc_timestamp TIMESTAMP,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, user_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.portfolios (
  portfolio_id BIGINT,
  user_id BIGINT,
  name STRING,
  base_currency STRING,
  risk_tolerance STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  _source_table STRING,
  _cdc_operation STRING,
  _cdc_timestamp TIMESTAMP,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, portfolio_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.crypto_trades (
  trade_id BIGINT,
  user_id BIGINT,
  portfolio_id BIGINT,
  symbol STRING,
  side STRING,
  price DECIMAL(20,8),
  quantity DECIMAL(20,8),
  fee DECIMAL(20,8),
  total DECIMAL(20,8),
  event_time TIMESTAMP,
  _source_table STRING,
  _cdc_operation STRING,
  _cdc_timestamp TIMESTAMP,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (days(event_time), bucket(16, trade_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.transactions (
  transaction_id BIGINT,
  user_id BIGINT,
  portfolio_id BIGINT,
  type STRING,
  amount DECIMAL(20,8),
  currency STRING,
  status STRING,
  reference_id BIGINT,
  created_at TIMESTAMP,
  _source_table STRING,
  _cdc_operation STRING,
  _cdc_timestamp TIMESTAMP,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (days(created_at), bucket(16, transaction_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.market_data (
  symbol STRING,
  price DECIMAL(20,8),
  bid DECIMAL(20,8),
  ask DECIMAL(20,8),
  volume_24h DECIMAL(20,8),
  change_24h_pct DECIMAL(10,4),
  high_24h DECIMAL(20,8),
  low_24h DECIMAL(20,8),
  event_time TIMESTAMP,
  _source_table STRING,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (days(event_time), bucket(16, symbol))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.risk_metrics (
  metric_id BIGINT,
  user_id BIGINT,
  portfolio_id BIGINT,
  var_95 DECIMAL(20,8),
  expected_shortfall DECIMAL(20,8),
  beta DECIMAL(10,4),
  sharpe_ratio DECIMAL(10,4),
  max_drawdown DECIMAL(20,8),
  calculated_at TIMESTAMP,
  _source_table STRING,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (days(calculated_at), bucket(16, metric_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.wallets (
  wallet_id BIGINT,
  user_id BIGINT,
  currency STRING,
  balance DECIMAL(20,8),
  locked_balance DECIMAL(20,8),
  address STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  _source_table STRING,
  _cdc_operation STRING,
  _cdc_timestamp TIMESTAMP,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, wallet_id))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS lake.silver.audit_log (
  log_id BIGINT,
  table_name STRING,
  record_id BIGINT,
  operation STRING,
  old_values STRING,
  new_values STRING,
  changed_by BIGINT,
  changed_at TIMESTAMP,
  _source_table STRING,
  _processed_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (days(changed_at))
TBLPROPERTIES ('format-version'='2');

-- GOLD LAYER --

CREATE NAMESPACE IF NOT EXISTS lake.gold;

-- User portfolio summary (aggregated view per user)
CREATE TABLE IF NOT EXISTS lake.gold.user_portfolio_summary (
  user_id BIGINT,
  portfolio_id BIGINT,
  portfolio_name STRING,
  base_currency STRING,
  total_trades BIGINT,
  total_volume DECIMAL(20,8),
  total_fees DECIMAL(20,8),
  realized_pnl DECIMAL(20,8),
  unrealized_pnl DECIMAL(20,8),
  total_deposits DECIMAL(20,8),
  total_withdrawals DECIMAL(20,8),
  net_position DECIMAL(20,8),
  last_trade_at TIMESTAMP,
  risk_tolerance STRING,
  kyc_status STRING,
  country_code STRING,
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, user_id))
TBLPROPERTIES ('format-version'='2');

-- Daily symbol trading statistics
CREATE TABLE IF NOT EXISTS lake.gold.daily_symbol_stats (
  symbol STRING,
  trade_date DATE,
  total_trades BIGINT,
  buy_trades BIGINT,
  sell_trades BIGINT,
  buy_volume DECIMAL(20,8),
  sell_volume DECIMAL(20,8),
  total_volume DECIMAL(20,8),
  avg_price DECIMAL(20,8),
  min_price DECIMAL(20,8),
  max_price DECIMAL(20,8),
  vwap DECIMAL(20,8),
  unique_traders BIGINT,
  total_fees DECIMAL(20,8),
  open_price DECIMAL(20,8),
  close_price DECIMAL(20,8),
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (trade_date, bucket(16, symbol))
TBLPROPERTIES ('format-version'='2');

-- User risk profile summary
CREATE TABLE IF NOT EXISTS lake.gold.user_risk_profile (
  user_id BIGINT,
  portfolio_id BIGINT,
  latest_var_95 DECIMAL(20,8),
  latest_expected_shortfall DECIMAL(20,8),
  latest_beta DECIMAL(10,4),
  latest_sharpe_ratio DECIMAL(10,4),
  latest_max_drawdown DECIMAL(20,8),
  var_trend_7d DECIMAL(20,8),
  risk_score DECIMAL(5,2),
  risk_category STRING,
  last_calculated_at TIMESTAMP,
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, user_id))
TBLPROPERTIES ('format-version'='2');

-- Wallet balances summary per user per currency
CREATE TABLE IF NOT EXISTS lake.gold.wallet_summary (
  user_id BIGINT,
  currency STRING,
  wallet_id BIGINT,
  available_balance DECIMAL(20,8),
  locked_balance DECIMAL(20,8),
  total_balance DECIMAL(20,8),
  last_updated TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, user_id), currency)
TBLPROPERTIES ('format-version'='2');

-- Top symbols by volume (rolling window)
CREATE TABLE IF NOT EXISTS lake.gold.top_symbols_by_volume (
  trade_date DATE,
  symbol STRING,
  rank_position INT,
  total_volume DECIMAL(20,8),
  total_trades BIGINT,
  avg_price DECIMAL(20,8),
  price_change_pct DECIMAL(10,4),
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (trade_date)
TBLPROPERTIES ('format-version'='2');

-- Hourly market data summary
CREATE TABLE IF NOT EXISTS lake.gold.hourly_market_summary (
  symbol STRING,
  hour_ts TIMESTAMP,
  open_price DECIMAL(20,8),
  high_price DECIMAL(20,8),
  low_price DECIMAL(20,8),
  close_price DECIMAL(20,8),
  avg_price DECIMAL(20,8),
  total_volume DECIMAL(20,8),
  trade_count BIGINT,
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (bucket(16, symbol))
TBLPROPERTIES ('format-version'='2');

-- Audit summary by table and operation
CREATE TABLE IF NOT EXISTS lake.gold.audit_summary (
  table_name STRING,
  operation STRING,
  event_date DATE,
  change_count BIGINT,
  unique_records BIGINT,
  updated_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (event_date, table_name)
TBLPROPERTIES ('format-version'='2');
