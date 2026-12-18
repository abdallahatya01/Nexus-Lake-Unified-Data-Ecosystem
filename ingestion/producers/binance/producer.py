import os
import time
import psycopg

DSN = os.getenv("POSTGRES_DSN", "postgresql://platform:change_me_local@localhost:5432/financial_db")

def main():
    # Deterministic local event generator; replace with Binance WebSocket client for live feed.
    trade_id = int(time.time() * 1000)
    with psycopg.connect(DSN) as conn:
        while True:
            trade_id += 1
            conn.execute(
                "INSERT INTO crypto_trades VALUES (%s,%s,%s,%s,NOW()) ON CONFLICT DO NOTHING",
                (trade_id, "BTCUSDT", 65000.25, 0.001),
            )
            conn.commit()
            time.sleep(1)

if __name__ == "__main__":
    main()
