"""Continuous financial data generator.

Writes a realistic batch of rows to every PostgreSQL source table every
INTERVAL_SECONDS (default 2s). Debezium captures the changes and the Spark
streaming job lands them in the Iceberg bronze layer.
"""
import os
import random
import time
from datetime import datetime, timezone

import psycopg

DSN = os.getenv(
    "POSTGRES_DSN",
    "postgresql://platform:change_me_local@postgres:5432/financial_db",
)
INTERVAL_SECONDS = float(os.getenv("INTERVAL_SECONDS", "2"))

SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD", "ADA-USD", "XRP-USD"]
SIDES = ["BUY", "SELL"]
TX_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRADE", "FEE", "REWARD"]
SEED_USERS = [
    ("alice@example.com", "Alice Johnson", "US"),
    ("bob@example.com", "Bob Smith", "GB"),
    ("carol@example.com", "Carol Diaz", "DE"),
    ("dave@example.com", "Dave Chen", "SG"),
    ("erin@example.com", "Erin Novak", "AE"),
]


def log(message):
    print(f"[{datetime.now(timezone.utc).isoformat()}] {message}", flush=True)


def connect():
    while True:
        try:
            conn = psycopg.connect(DSN, autocommit=False)
            log("connected to PostgreSQL")
            return conn
        except Exception as exc:
            log(f"database not ready ({exc}); retrying in 3s")
            time.sleep(3)


def ensure_seed_data(conn):
    users = []
    with conn.cursor() as cur:
        for email, full_name, country in SEED_USERS:
            cur.execute(
                """
                INSERT INTO users (email, full_name, country_code, kyc_status)
                VALUES (%s, %s, %s, 'approved')
                ON CONFLICT (email) DO UPDATE SET updated_at = NOW()
                RETURNING user_id
                """,
                (email, full_name, country),
            )
            users.append(cur.fetchone()[0])

        portfolios = []
        for index, user_id in enumerate(users):
            name = f"Portfolio {index + 1}"
            cur.execute(
                "SELECT portfolio_id FROM portfolios WHERE user_id = %s AND name = %s",
                (user_id, name),
            )
            row = cur.fetchone()
            if row:
                portfolio_id = row[0]
            else:
                cur.execute(
                    """
                    INSERT INTO portfolios (user_id, name, base_currency, risk_tolerance)
                    VALUES (%s, %s, 'USD', %s)
                    RETURNING portfolio_id
                    """,
                    (user_id, name, random.choice(["conservative", "moderate", "aggressive"])),
                )
                portfolio_id = cur.fetchone()[0]
            portfolios.append(portfolio_id)

        for user_id in users:
            cur.execute(
                """
                INSERT INTO wallets (user_id, currency, balance, address)
                VALUES (%s, 'USD', 10000, %s)
                ON CONFLICT (user_id, currency) DO UPDATE
                SET balance = wallets.balance, updated_at = NOW()
                """,
                (user_id, f"0x{random.getrandbits(160):040x}"),
            )
    conn.commit()
    log(f"seeded {len(users)} users and {len(portfolios)} portfolios")
    return users, portfolios


def emit_batch(conn, users, portfolios, tick):
    now = datetime.now(timezone.utc)
    owner_index = random.randrange(len(users))
    user_id = users[owner_index]
    portfolio_id = portfolios[owner_index]
    symbol = random.choice(SYMBOLS)
    side = random.choice(SIDES)
    price = round(random.uniform(20, 70000), 8)
    quantity = round(random.uniform(0.0001, 2.5), 8)
    total = round(price * quantity, 8)
    fee = round(total * 0.001, 8)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO crypto_trades
                (user_id, portfolio_id, symbol, side, price, quantity, fee, total, event_time)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING trade_id
            """,
            (user_id, portfolio_id, symbol, side, price, quantity, fee, total, now),
        )
        trade_id = cur.fetchone()[0]

        cur.execute(
            """
            INSERT INTO transactions
                (user_id, portfolio_id, type, amount, currency, status, reference_id, created_at)
            VALUES (%s, %s, %s, %s, 'USD', 'completed', %s, %s)
            """,
            (user_id, portfolio_id, random.choice(TX_TYPES), round(random.uniform(10, 5000), 8), trade_id, now),
        )

        bid = round(price * random.uniform(0.995, 0.999), 8)
        ask = round(price * random.uniform(1.001, 1.005), 8)
        cur.execute(
            """
            INSERT INTO market_data
                (symbol, price, bid, ask, volume_24h, change_24h_pct, high_24h, low_24h, event_time)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                symbol,
                price,
                bid,
                ask,
                round(random.uniform(1000, 500000), 8),
                round(random.uniform(-8, 8), 4),
                round(price * 1.05, 8),
                round(price * 0.95, 8),
                now,
            ),
        )

        cur.execute(
            """
            INSERT INTO risk_metrics
                (user_id, portfolio_id, var_95, expected_shortfall, beta, sharpe_ratio, max_drawdown, calculated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                user_id,
                portfolio_id,
                round(random.uniform(100, 10000), 8),
                round(random.uniform(150, 15000), 8),
                round(random.uniform(0.1, 2.5), 4),
                round(random.uniform(-1, 3), 4),
                round(random.uniform(0.01, 0.4), 8),
                now,
            ),
        )

        cur.execute(
            """
            INSERT INTO wallets (user_id, currency, balance, locked_balance, address, updated_at)
            VALUES (%s, 'USD', %s, 0, %s, NOW())
            ON CONFLICT (user_id, currency) DO UPDATE
            SET balance = wallets.balance + EXCLUDED.balance, updated_at = NOW()
            """,
            (user_id, round(random.uniform(1, 100), 8), f"0x{random.getrandbits(160):040x}"),
        )

        cur.execute(
            """
            INSERT INTO audit_log
                (table_name, record_id, operation, old_values, new_values, changed_by, changed_at)
            VALUES ('crypto_trades', %s, 'INSERT', NULL, %s::jsonb, %s, %s)
            """,
            (
                trade_id,
                f'{{"trade_id": {trade_id}, "symbol": "{symbol}", "side": "{side}", "total": {total}}}',
                user_id,
                now,
            ),
        )

        if tick % 5 == 0:
            cur.execute(
                "UPDATE users SET updated_at = NOW() WHERE user_id = %s", (user_id,)
            )
            cur.execute(
                "UPDATE portfolios SET updated_at = NOW() WHERE portfolio_id = %s",
                (portfolio_id,),
            )

    conn.commit()
    log(
        f"tick {tick}: trade={trade_id} user={user_id} {side} {quantity} {symbol} @ {price} total={total}"
    )


def main():
    conn = connect()
    users, portfolios = ensure_seed_data(conn)
    tick = 0
    while True:
        tick += 1
        try:
            emit_batch(conn, users, portfolios, tick)
        except Exception as exc:
            log(f"batch failed ({exc}); reconnecting")
            try:
                conn.rollback()
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            conn = connect()
            users, portfolios = ensure_seed_data(conn)
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
