-- ============================================================================
-- GOLD STAGE - Advanced SQL Queries
-- Lakehouse Platform: Nessie / Iceberg catalog (lake.gold namespace)
-- ============================================================================

-- 1. Top users by portfolio value and trade volume
SELECT
  ups.user_id,
  u.email,
  u.full_name,
  ups.portfolio_name,
  ups.base_currency,
  ups.total_trades,
  ups.total_volume,
  ups.total_fees,
  ups.net_position,
  urp.risk_score,
  urp.risk_category,
  u.country_code,
  u.kyc_status
FROM lake.gold.user_portfolio_summary ups
JOIN lake.silver.users u ON u.user_id = ups.user_id
JOIN lake.gold.user_risk_profile urp ON urp.user_id = ups.user_id
ORDER BY ups.total_volume DESC
LIMIT 100;

-- 2. Daily symbol performance with price change and volume rank
SELECT
  dss.symbol,
  dss.trade_date,
  dss.total_trades,
  dss.buy_trades,
  dss.sell_trades,
  dss.total_volume,
  dss.vwap,
  dss.min_price,
  dss.max_price,
  dss.open_price,
  dss.close_price,
  ROUND(((dss.close_price - dss.open_price) / dss.open_price) * 100, 4) AS daily_return_pct,
  tsv.rank_position
FROM lake.gold.daily_symbol_stats dss
JOIN lake.gold.top_symbols_by_volume tsv
  ON tsv.symbol = dss.symbol AND tsv.trade_date = dss.trade_date
WHERE dss.trade_date >= CURRENT_DATE - INTERVAL '30' DAY
ORDER BY dss.trade_date DESC, tsv.rank_position;

-- 3. User risk trend analysis (VAR trend vs drawdown)
SELECT
  urp.user_id,
  u.email,
  urp.latest_var_95,
  urp.var_trend_7d,
  urp.latest_max_drawdown,
  urp.latest_sharpe_ratio,
  urp.latest_beta,
  urp.risk_score,
  urp.risk_category,
  CASE
    WHEN urp.var_trend_7d > 0 AND urp.risk_category = 'HIGH' THEN 'ESCALATING_RISK'
    WHEN urp.var_trend_7d < 0 AND urp.risk_category = 'HIGH' THEN 'MITIGATING'
    WHEN urp.risk_category = 'LOW' THEN 'STABLE'
    ELSE 'MONITOR'
  END AS risk_action
FROM lake.gold.user_risk_profile urp
JOIN lake.silver.users u ON u.user_id = urp.user_id
ORDER BY urp.risk_score DESC;

-- 4. Wallet balances by currency with available vs locked
SELECT
  ws.user_id,
  u.email,
  ws.currency,
  ws.available_balance,
  ws.locked_balance,
  ws.total_balance,
  ROUND(ws.locked_balance / NULLIF(ws.total_balance, 0) * 100, 2) AS locked_pct
FROM lake.gold.wallet_summary ws
JOIN lake.silver.users u ON u.user_id = ws.user_id
ORDER BY ws.total_balance DESC;

-- 5. Hourly market volatility (high - low spread) by symbol
SELECT
  hms.symbol,
  hms.hour_ts,
  hms.open_price,
  hms.high_price,
  hms.low_price,
  hms.close_price,
  hms.avg_price,
  hms.total_volume,
  hms.trade_count,
  ROUND((hms.high_price - hms.low_price) / NULLIF(hms.open_price, 0) * 100, 4) AS hourly_volatility_pct
FROM lake.gold.hourly_market_summary hms
WHERE hms.hour_ts >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
ORDER BY hms.symbol, hms.hour_ts DESC;

-- 6. Audit activity heatmap by table and operation
SELECT
  asy.table_name,
  asy.operation,
  asy.event_date,
  asy.change_count,
  asy.unique_records,
  ROUND(asy.change_count::NUMERIC / NULLIF(asy.unique_records, 0), 2) AS changes_per_record
FROM lake.gold.audit_summary asy
WHERE asy.event_date >= CURRENT_DATE - INTERVAL '7' DAY
ORDER BY asy.change_count DESC;

-- 7. Cross-layer: users with high trade volume but low wallet balance
SELECT
  ups.user_id,
  u.email,
  ups.total_volume,
  ups.total_trades,
  COALESCE(ws_sum.total_balance, 0) AS total_wallet_balance,
  ROUND(ups.total_volume / NULLIF(COALESCE(ws_sum.total_balance, 0), 0), 2) AS volume_to_balance_ratio
FROM lake.gold.user_portfolio_summary ups
JOIN lake.silver.users u ON u.user_id = ups.user_id
LEFT JOIN (
  SELECT user_id, SUM(total_balance) AS total_balance
  FROM lake.gold.wallet_summary
  GROUP BY user_id
) ws_sum ON ws_sum.user_id = ups.user_id
WHERE ups.total_volume > 10000
ORDER BY volume_to_balance_ratio DESC;

-- 8. Symbol correlation: daily volume vs price change
SELECT
  dss.symbol,
  dss.trade_date,
  dss.total_volume,
  ROUND(((dss.close_price - dss.open_price) / dss.open_price) * 100, 4) AS price_change_pct,
  dss.unique_traders,
  dss.total_fees
FROM lake.gold.daily_symbol_stats dss
WHERE dss.trade_date >= CURRENT_DATE - INTERVAL '7' DAY
ORDER BY dss.total_volume DESC;

-- 9. Portfolio risk distribution summary
SELECT
  urp.risk_category,
  COUNT(*) AS user_count,
  AVG(urp.latest_var_95) AS avg_var_95,
  AVG(urp.latest_sharpe_ratio) AS avg_sharpe,
  AVG(urp.latest_max_drawdown) AS avg_max_drawdown
FROM lake.gold.user_risk_profile urp
GROUP BY urp.risk_category
ORDER BY user_count DESC;

-- 10. Recent trade activity by user (last 24 hours aggregated)
SELECT
  u.user_id,
  u.email,
  COUNT(st.trade_id) AS trades_24h,
  SUM(st.total) AS volume_24h
FROM lake.silver.users u
LEFT JOIN lake.silver.crypto_trades st
  ON st.user_id = u.user_id
  AND st.event_time >= CURRENT_TIMESTAMP - INTERVAL '24' HOUR
GROUP BY u.user_id, u.email
ORDER BY volume_24h DESC NULLS LAST
LIMIT 50;

-- ============================================================================
-- Iceberg table maintenance (optional, run periodically)
-- ============================================================================
-- CALL lake.system.expire_snapshots(table => 'lake.gold.user_portfolio_summary', older_than => TIMESTAMP '2024-01-01');
-- CALL lake.system.rewrite_data_files(table => 'lake.gold.daily_symbol_stats');
