-- Cassandra queries for lakehouse analytics

-- Insert user activity event
INSERT INTO user_activity (user_id, event_date, event_time, event_type, symbol, amount, currency, channel, ip_address, user_agent)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- Query user activity by user and date range
SELECT * FROM user_activity
WHERE user_id = ? AND event_date = ? AND event_time >= ? AND event_time <= ?;

-- Insert order book snapshot
INSERT INTO order_book_snapshots (symbol, snapshot_time, bid_price, bid_qty, ask_price, ask_qty, spread, mid_price)
VALUES (?, ?, ?, ?, ?, ?, ?, ?);

-- Query latest order book snapshots for a symbol
SELECT * FROM order_book_snapshots
WHERE symbol = ? AND snapshot_time <= ?
ORDER BY snapshot_time DESC LIMIT 1;

-- Insert/update user holdings
INSERT INTO user_holdings (user_id, symbol, portfolio_id, total_quantity, avg_cost, last_price, unrealized_pnl, realized_pnl, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);

-- Query holdings for a user
SELECT * FROM user_holdings WHERE user_id = ?;

-- Insert daily trade stats
INSERT INTO daily_trade_stats (symbol, trade_date, trade_count, buy_volume, sell_volume, total_volume, avg_price, min_price, max_price, vwap, unique_traders)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- Query daily trade stats for symbol
SELECT * FROM daily_trade_stats WHERE symbol = ? AND trade_date >= ? AND trade_date <= ?;

-- Insert price alert
INSERT INTO price_alerts (user_id, alert_id, symbol, target_price, condition_type, is_active, triggered_at, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?);

-- Query active alerts for a user
SELECT * FROM price_alerts WHERE user_id = ? AND is_active = ?;

-- Query order book by time (materialized view)
SELECT * FROM order_book_by_time WHERE snapshot_time = ?;

-- Query holdings by symbol (materialized view)
SELECT * FROM holdings_by_symbol WHERE symbol = ?;
