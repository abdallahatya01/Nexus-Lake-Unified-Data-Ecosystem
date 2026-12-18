-- PostgreSQL source schema (7+ tables)
-- Debezium publication captures all CDC changes for streaming ingestion.

CREATE TABLE IF NOT EXISTS users (
  user_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  email VARCHAR(255) NOT NULL UNIQUE,
  full_name VARCHAR(255) NOT NULL,
  country_code CHAR(2) NOT NULL,
  kyc_status VARCHAR(20) NOT NULL DEFAULT 'pending',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS portfolios (
  portfolio_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(user_id),
  name VARCHAR(255) NOT NULL,
  base_currency CHAR(3) NOT NULL DEFAULT 'USD',
  risk_tolerance VARCHAR(20) NOT NULL DEFAULT 'moderate',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS crypto_trades (
  trade_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(user_id),
  portfolio_id BIGINT REFERENCES portfolios(portfolio_id),
  symbol VARCHAR(20) NOT NULL,
  side VARCHAR(10) NOT NULL CHECK (side IN ('BUY','SELL')),
  price NUMERIC(20,8) NOT NULL,
  quantity NUMERIC(20,8) NOT NULL,
  fee NUMERIC(20,8) NOT NULL DEFAULT 0,
  total NUMERIC(20,8) NOT NULL,
  event_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transactions (
  transaction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(user_id),
  portfolio_id BIGINT REFERENCES portfolios(portfolio_id),
  type VARCHAR(20) NOT NULL CHECK (type IN ('DEPOSIT','WITHDRAWAL','TRADE','FEE','REWARD')),
  amount NUMERIC(20,8) NOT NULL,
  currency CHAR(3) NOT NULL DEFAULT 'USD',
  status VARCHAR(20) NOT NULL DEFAULT 'pending',
  reference_id BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS market_data (
  symbol VARCHAR(20) NOT NULL,
  price NUMERIC(20,8) NOT NULL,
  bid NUMERIC(20,8),
  ask NUMERIC(20,8),
  volume_24h NUMERIC(20,8),
  change_24h_pct NUMERIC(10,4),
  high_24h NUMERIC(20,8),
  low_24h NUMERIC(20,8),
  event_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (symbol, event_time)
);

CREATE TABLE IF NOT EXISTS risk_metrics (
  metric_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(user_id),
  portfolio_id BIGINT REFERENCES portfolios(portfolio_id),
  var_95 NUMERIC(20,8),
  expected_shortfall NUMERIC(20,8),
  beta NUMERIC(10,4),
  sharpe_ratio NUMERIC(10,4),
  max_drawdown NUMERIC(20,8),
  calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS wallets (
  wallet_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(user_id),
  currency CHAR(3) NOT NULL,
  balance NUMERIC(20,8) NOT NULL DEFAULT 0,
  locked_balance NUMERIC(20,8) NOT NULL DEFAULT 0,
  address VARCHAR(255),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (user_id, currency)
);

CREATE TABLE IF NOT EXISTS audit_log (
  log_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  table_name VARCHAR(100) NOT NULL,
  record_id BIGINT NOT NULL,
  operation VARCHAR(10) NOT NULL CHECK (operation IN ('INSERT','UPDATE','DELETE')),
  old_values JSONB,
  new_values JSONB,
  changed_by BIGINT REFERENCES users(user_id),
  changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for CDC and query performance
CREATE INDEX IF NOT EXISTS idx_crypto_trades_user_id ON crypto_trades(user_id);
CREATE INDEX IF NOT EXISTS idx_crypto_trades_symbol ON crypto_trades(symbol);
CREATE INDEX IF NOT EXISTS idx_crypto_trades_event_time ON crypto_trades(event_time);
CREATE INDEX IF NOT EXISTS idx_transactions_user_id ON transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_market_data_symbol_time ON market_data(symbol, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_risk_metrics_user_id ON risk_metrics(user_id);
CREATE INDEX IF NOT EXISTS idx_audit_log_table_record ON audit_log(table_name, record_id);

-- Debezium publication for all source tables
CREATE PUBLICATION dbz_publication FOR TABLE users, portfolios, crypto_trades, transactions, market_data, risk_metrics, wallets, audit_log;

-- Grant permissions
GRANT ALL ON ALL TABLES IN SCHEMA public TO CURRENT_USER;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO CURRENT_USER;
