-- Cassandra schema for high-throughput analytics and time-series access
CREATE KEYSPACE IF NOT EXISTS lakehouse WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE lakehouse;

-- User session and activity time-series (query by user + time)
CREATE TABLE IF NOT EXISTS user_activity (
  user_id bigint,
  event_date text,          -- yyyy-MM-dd
  event_time timestamp,
  event_type text,
  symbol text,
  amount decimal,
  currency text,
  channel text,
  ip_address text,
  user_agent text,
  PRIMARY KEY ((user_id, event_date), event_time)
) WITH CLUSTERING ORDER BY (event_time DESC);

-- Symbol order book snapshots (query by symbol + time)
CREATE TABLE IF NOT EXISTS order_book_snapshots (
  symbol text,
  snapshot_time timestamp,
  bid_price decimal,
  bid_qty decimal,
  ask_price decimal,
  ask_qty decimal,
  spread decimal,
  mid_price decimal,
  PRIMARY KEY ((symbol), snapshot_time)
) WITH CLUSTERING ORDER BY (snapshot_time DESC);

-- Portfolio holdings denormalized (query by user)
CREATE TABLE IF NOT EXISTS user_holdings (
  user_id bigint,
  symbol text,
  portfolio_id bigint,
  total_quantity decimal,
  avg_cost decimal,
  last_price decimal,
  unrealized_pnl decimal,
  realized_pnl decimal,
  updated_at timestamp,
  PRIMARY KEY ((user_id), symbol)
);

-- Trade aggregation by symbol and day (query for dashboards)
CREATE TABLE IF NOT EXISTS daily_trade_stats (
  symbol text,
  trade_date text,          -- yyyy-MM-dd
  trade_count bigint,
  buy_volume decimal,
  sell_volume decimal,
  total_volume decimal,
  avg_price decimal,
  min_price decimal,
  max_price decimal,
  vwap decimal,
  unique_traders bigint,
  PRIMARY KEY ((symbol), trade_date)
);

-- Alert state and thresholds (query by user)
CREATE TABLE IF NOT EXISTS price_alerts (
  user_id bigint,
  alert_id bigint,
  symbol text,
  target_price decimal,
  condition_type text,      -- 'above' or 'below'
  is_active boolean,
  triggered_at timestamp,
  created_at timestamp,
  PRIMARY KEY ((user_id), alert_id)
);
