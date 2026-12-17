"""
Great Expectations validation suite for the Lakehouse Platform.
Validates Postgres source tables, Iceberg/Nessie silver & gold tables,
and Cassandra tables. Run via the GE CLI or integrate into Airflow DAGs.
"""
# ---------------------------------------------------------------------------
# POSTGRES SOURCE EXPECTATIONS
# ---------------------------------------------------------------------------
POSTGRES_USERS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "email", "full_name", "country_code", "kyc_status", "created_at", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "email"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "email", "regex": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "email"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "kyc_status", "value_set": ["pending", "approved", "rejected", "under_review"]}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "country_code", "regex": r"^[A-Z]{2}$"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "user_id", "min_value": 1}},
]

POSTGRES_PORTFOLIOS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["portfolio_id", "user_id", "name", "base_currency", "risk_tolerance", "created_at", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "portfolio_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "portfolio_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "base_currency", "regex": r"^[A-Z]{3}$"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "risk_tolerance", "value_set": ["conservative", "moderate", "aggressive"]}},
]

POSTGRES_CRYPTO_TRADES_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["trade_id", "user_id", "portfolio_id", "symbol", "side", "price", "quantity", "fee", "total", "event_time"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "trade_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "trade_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "side", "value_set": ["BUY", "SELL"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "price"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "quantity"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "quantity", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "total"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_time"}},
]

POSTGRES_TRANSACTIONS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["transaction_id", "user_id", "portfolio_id", "type", "amount", "currency", "status", "reference_id", "created_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "transaction_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "transaction_id"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "type", "value_set": ["DEPOSIT", "WITHDRAWAL", "TRADE", "FEE", "REWARD"]}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "currency", "regex": r"^[A-Z]{3}$"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "status", "value_set": ["pending", "completed", "failed", "cancelled"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "amount"}},
]

POSTGRES_MARKET_DATA_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["symbol", "price", "bid", "ask", "volume_24h", "change_24h_pct", "high_24h", "low_24h", "event_time"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "price"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_time"}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["symbol", "event_time"]}},
]

POSTGRES_RISK_METRICS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["metric_id", "user_id", "portfolio_id", "var_95", "expected_shortfall", "beta", "sharpe_ratio", "max_drawdown", "calculated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "metric_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "metric_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
]

POSTGRES_WALLETS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["wallet_id", "user_id", "currency", "balance", "locked_balance", "address", "created_at", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "wallet_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "wallet_id"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "currency", "regex": r"^[A-Z]{3}$"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "balance", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "locked_balance", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["user_id", "currency"]}},
]

POSTGRES_AUDIT_LOG_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["log_id", "table_name", "record_id", "operation", "old_values", "new_values", "changed_by", "changed_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "log_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "log_id"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "operation", "value_set": ["INSERT", "UPDATE", "DELETE"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "changed_at"}},
]

# ---------------------------------------------------------------------------
# ICEBERG / NESSIE SILVER EXPECTATIONS
# ---------------------------------------------------------------------------
SILVER_COMMON_EXPECTATIONS = [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "_processed_at"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "_source_table"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "_cdc_operation"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "_cdc_timestamp"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "_cdc_operation", "value_set": ["c", "r", "u", "d"]}},
]

SILVER_USERS_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "email", "regex": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "kyc_status", "value_set": ["pending", "approved", "rejected", "under_review"]}},
]

SILVER_CRYPTO_TRADES_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "trade_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "trade_id"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "side", "value_set": ["BUY", "SELL"]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "quantity", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_time"}},
]

SILVER_TRANSACTIONS_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "transaction_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "transaction_id"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "type", "value_set": ["DEPOSIT", "WITHDRAWAL", "TRADE", "FEE", "REWARD"]}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "status", "value_set": ["pending", "completed", "failed", "cancelled"]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "amount", "min_value": 0}},
]

SILVER_MARKET_DATA_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "price"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["symbol", "event_time"]}},
]

SILVER_RISK_METRICS_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "metric_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "metric_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
]

SILVER_WALLETS_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "wallet_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "wallet_id"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "balance", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "locked_balance", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["user_id", "currency"]}},
]

SILVER_AUDIT_LOG_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "log_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "log_id"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "operation", "value_set": ["INSERT", "UPDATE", "DELETE"]}},
]

SILVER_PORTFOLIOS_EXPECTATIONS = SILVER_COMMON_EXPECTATIONS + [
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "portfolio_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "portfolio_id"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "base_currency", "regex": r"^[A-Z]{3}$"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "risk_tolerance", "value_set": ["conservative", "moderate", "aggressive"]}},
]

# ---------------------------------------------------------------------------
# ICEBERG / NESSIE GOLD EXPECTATIONS
# ---------------------------------------------------------------------------
GOLD_USER_PORTFOLIO_SUMMARY_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "portfolio_id", "portfolio_name", "base_currency", "total_trades", "total_volume", "total_fees", "realized_pnl", "unrealized_pnl", "total_deposits", "total_withdrawals", "net_position", "last_trade_at", "risk_tolerance", "kyc_status", "country_code", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["user_id", "portfolio_id"]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_trades", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_volume", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_fees", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

GOLD_DAILY_SYMBOL_STATS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["symbol", "trade_date", "total_trades", "buy_trades", "sell_trades", "buy_volume", "sell_volume", "total_volume", "avg_price", "min_price", "max_price", "vwap", "unique_traders", "total_fees", "open_price", "close_price", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "trade_date"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_trades", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_volume", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "avg_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "min_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "max_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "vwap", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["symbol", "trade_date"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

GOLD_USER_RISK_PROFILE_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "portfolio_id", "latest_var_95", "latest_expected_shortfall", "latest_beta", "latest_sharpe_ratio", "latest_max_drawdown", "var_trend_7d", "risk_score", "risk_category", "last_calculated_at", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "risk_score", "min_value": 0, "max_value": 10}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "risk_category", "value_set": ["LOW", "MEDIUM", "HIGH"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

GOLD_WALLET_SUMMARY_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "currency", "wallet_id", "available_balance", "locked_balance", "total_balance", "last_updated"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "currency"}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["user_id", "currency"]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "available_balance", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "locked_balance", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_balance", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "last_updated"}},
]

GOLD_TOP_SYMBOLS_BY_VOLUME_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["trade_date", "symbol", "rank_position", "total_volume", "total_trades", "avg_price", "price_change_pct", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "trade_date"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "rank_position", "min_value": 1, "max_value": 10}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_volume", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["trade_date", "symbol"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

GOLD_HOURLY_MARKET_SUMMARY_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["symbol", "hour_ts", "open_price", "high_price", "low_price", "close_price", "avg_price", "total_volume", "trade_count", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "hour_ts"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "open_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "high_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "low_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "close_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "avg_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_volume", "min_value": 0}},
    {"expectation_type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["symbol", "hour_ts"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

GOLD_AUDIT_SUMMARY_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["table_name", "operation", "event_date", "change_count", "unique_records", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "table_name"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "operation"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_date"}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "operation", "value_set": ["INSERT", "UPDATE", "DELETE"]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "change_count", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "unique_records", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "updated_at"}},
]

# ---------------------------------------------------------------------------
# CASSANDRA EXPECTATIONS
# ---------------------------------------------------------------------------
CASSANDRA_USER_ACTIVITY_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "event_date", "event_time", "event_type", "symbol", "amount", "currency", "channel", "ip_address", "user_agent"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_date"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "event_time"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "event_date", "regex": r"^\d{4}-\d{2}-\d{2}$"}},
    {"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "currency", "regex": r"^[A-Z]{3}$"}},
]

CASSANDRA_ORDER_BOOK_SNAPSHOTS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["symbol", "snapshot_time", "bid_price", "bid_qty", "ask_price", "ask_qty", "spread", "mid_price"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "snapshot_time"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "bid_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "ask_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "spread", "min_value": 0}},
]

CASSANDRA_USER_HOLDINGS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "symbol", "portfolio_id", "total_quantity", "avg_cost", "last_price", "unrealized_pnl", "realized_pnl", "updated_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_quantity", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "avg_cost", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "last_price", "min_value": 0}},
]

CASSANDRA_DAILY_TRADE_STATS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["symbol", "trade_date", "trade_count", "buy_volume", "sell_volume", "total_volume", "avg_price", "min_price", "max_price", "vwap", "unique_traders"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "trade_date"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "trade_count", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "total_volume", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "avg_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "vwap", "min_value": 0}},
]

CASSANDRA_PRICE_ALERTS_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["user_id", "alert_id", "symbol", "target_price", "condition_type", "is_active", "triggered_at", "created_at"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "user_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "alert_id"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "symbol"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "target_price"}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "target_price", "min_value": 0}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "condition_type", "value_set": ["above", "below"]}},
    {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "is_active", "value_set": [True, False]}},
    {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "alert_id", "min_value": 0}},
]

# ---------------------------------------------------------------------------
# ICEBERG / NESSIE BRONZE EXPECTATIONS (raw append-only CDC)
# ---------------------------------------------------------------------------
BRONZE_COMMON_EXPECTATIONS = [
    {"expectation_type": "expect_table_columns_to_match_set", "kwargs": {"column_set": ["message_key", "payload", "kafka_timestamp"]}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "payload"}},
    {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "kafka_timestamp"}},
]

BRONZE_TABLES = [
    "users", "portfolios", "crypto_trades", "transactions",
    "market_data", "risk_metrics", "wallets", "audit_log",
]

# ---------------------------------------------------------------------------
# ALL EXPECTATIONS REGISTRY (mapped by table)
# ---------------------------------------------------------------------------
ALL_EXPECTATIONS = {
    # Iceberg bronze
    **{f"lake.bronze.{t}_raw": list(BRONZE_COMMON_EXPECTATIONS) for t in BRONZE_TABLES},
    # Postgres source
    "postgres.public.users": POSTGRES_USERS_EXPECTATIONS,
    "postgres.public.portfolios": POSTGRES_PORTFOLIOS_EXPECTATIONS,
    "postgres.public.crypto_trades": POSTGRES_CRYPTO_TRADES_EXPECTATIONS,
    "postgres.public.transactions": POSTGRES_TRANSACTIONS_EXPECTATIONS,
    "postgres.public.market_data": POSTGRES_MARKET_DATA_EXPECTATIONS,
    "postgres.public.risk_metrics": POSTGRES_RISK_METRICS_EXPECTATIONS,
    "postgres.public.wallets": POSTGRES_WALLETS_EXPECTATIONS,
    "postgres.public.audit_log": POSTGRES_AUDIT_LOG_EXPECTATIONS,
    # Iceberg silver
    "lake.silver.users": SILVER_USERS_EXPECTATIONS,
    "lake.silver.portfolios": SILVER_PORTFOLIOS_EXPECTATIONS,
    "lake.silver.crypto_trades": SILVER_CRYPTO_TRADES_EXPECTATIONS,
    "lake.silver.transactions": SILVER_TRANSACTIONS_EXPECTATIONS,
    "lake.silver.market_data": SILVER_MARKET_DATA_EXPECTATIONS,
    "lake.silver.risk_metrics": SILVER_RISK_METRICS_EXPECTATIONS,
    "lake.silver.wallets": SILVER_WALLETS_EXPECTATIONS,
    "lake.silver.audit_log": SILVER_AUDIT_LOG_EXPECTATIONS,
    # Iceberg gold
    "lake.gold.user_portfolio_summary": GOLD_USER_PORTFOLIO_SUMMARY_EXPECTATIONS,
    "lake.gold.daily_symbol_stats": GOLD_DAILY_SYMBOL_STATS_EXPECTATIONS,
    "lake.gold.user_risk_profile": GOLD_USER_RISK_PROFILE_EXPECTATIONS,
    "lake.gold.wallet_summary": GOLD_WALLET_SUMMARY_EXPECTATIONS,
    "lake.gold.top_symbols_by_volume": GOLD_TOP_SYMBOLS_BY_VOLUME_EXPECTATIONS,
    "lake.gold.hourly_market_summary": GOLD_HOURLY_MARKET_SUMMARY_EXPECTATIONS,
    "lake.gold.audit_summary": GOLD_AUDIT_SUMMARY_EXPECTATIONS,
    # Cassandra
    "cassandra.lakehouse.user_activity": CASSANDRA_USER_ACTIVITY_EXPECTATIONS,
    "cassandra.lakehouse.order_book_snapshots": CASSANDRA_ORDER_BOOK_SNAPSHOTS_EXPECTATIONS,
    "cassandra.lakehouse.user_holdings": CASSANDRA_USER_HOLDINGS_EXPECTATIONS,
    "cassandra.lakehouse.daily_trade_stats": CASSANDRA_DAILY_TRADE_STATS_EXPECTATIONS,
    "cassandra.lakehouse.price_alerts": CASSANDRA_PRICE_ALERTS_EXPECTATIONS,
}

# Every table must exist and be non-empty unless explicitly allowed to be empty.
EMPTY_ALLOWED_TABLES = {"cassandra.lakehouse.price_alerts"}
for _table, _exps in ALL_EXPECTATIONS.items():
    if not any(e["expectation_type"] == "expect_table_row_count_to_be_between" for e in _exps):
        _exps.append({
            "expectation_type": "expect_table_row_count_to_be_between",
            "kwargs": {"min_value": 0 if _table in EMPTY_ALLOWED_TABLES else 1},
        })

EXPECTATION_COUNT = sum(len(v) for v in ALL_EXPECTATIONS.values())
print(f"Great Expectations suite loaded: {len(ALL_EXPECTATIONS)} tables, {EXPECTATION_COUNT} total expectations")
