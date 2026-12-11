"""Populates Cloud Gold aggregate tables (agg_daily_crypto_ohlcv & agg_daily_cross_exchange_spread) by quarter on Athena."""

from __future__ import annotations

import os
import time
import boto3


def get_athena_client(region: str, profile: str | None = None):
    if profile:
        return boto3.Session(profile_name=profile, region_name=region).client("athena")
    return boto3.client("athena", region_name=region)


def run_athena_query(athena, sql: str, output_s3: str, label: str) -> str:
    resp = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": "crypto_gold"},
        ResultConfiguration={"OutputLocation": output_s3},
    )
    qid = resp["QueryExecutionId"]
    while True:
        q = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state == "SUCCEEDED":
            print(f"[OK] {label}", flush=True)
            return qid
        if state in ("FAILED", "CANCELLED"):
            reason = q["Status"].get("StateChangeReason", "Unknown")
            raise RuntimeError(f"[FAIL] {label}: {reason}")
        time.sleep(2)


def main() -> None:
    region = os.getenv("AWS_REGION", "ap-southeast-2")
    profile = os.getenv("AWS_PROFILE") or None
    output_s3 = os.getenv("ATHENA_OUTPUT_S3", "s3://project-crypto-hybrid-lakehouse/athena-results/")
    athena = get_athena_client(region=region, profile=profile)

    quarters = []
    for y in range(2021, 2027):
        quarters.extend([
            (f"{y}-01-01", f"{y}-04-01"),
            (f"{y}-04-01", f"{y}-07-01"),
            (f"{y}-07-01", f"{y}-10-01"),
            (f"{y}-10-01", f"{y + 1}-01-01"),
        ])

    for q_start, q_end in quarters:
        sql_ohlcv = f"""
        INSERT INTO crypto_gold.agg_daily_crypto_ohlcv
        SELECT
            exchange,
            canonical_symbol,
            base_currency,
            quote_currency,
            CAST("timestamp" AS DATE) AS trade_date,
            min_by(open, "timestamp") AS open_price,
            max(high) AS high_price,
            min(low) AS low_price,
            max_by(close, "timestamp") AS close_price,
            sum(volume) AS total_volume,
            coalesce(sum(trade_count), 0) AS total_trades,
            count(*) AS minute_bars_count,
            CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP) AS last_updated_at
        FROM crypto_silver.bars
        WHERE "timestamp" >= TIMESTAMP '{q_start} 00:00:00'
          AND "timestamp" <  TIMESTAMP '{q_end} 00:00:00'
        GROUP BY 1, 2, 3, 4, 5
        """
        run_athena_query(athena, sql_ohlcv, output_s3, f"4.3 OHLCV [{q_start} -> {q_end})")

    for q_start, q_end in quarters:
        sql_spread = f"""
        INSERT INTO crypto_gold.agg_daily_cross_exchange_spread
        WITH alpaca AS (
            SELECT base_currency, trade_date, close_price, total_volume
            FROM crypto_gold.agg_daily_crypto_ohlcv
            WHERE exchange = 'alpaca'
              AND trade_date >= DATE '{q_start}'
              AND trade_date <  DATE '{q_end}'
        ),
        binance AS (
            SELECT base_currency, trade_date, close_price, total_volume
            FROM crypto_gold.agg_daily_crypto_ohlcv
            WHERE exchange = 'binance'
              AND trade_date >= DATE '{q_start}'
              AND trade_date <  DATE '{q_end}'
        )
        SELECT
            a.base_currency,
            a.trade_date,
            a.close_price AS alpaca_close,
            a.total_volume AS alpaca_volume,
            b.close_price AS binance_close,
            b.total_volume AS binance_volume,
            round(a.close_price - b.close_price, 6) AS spread_abs,
            round(((a.close_price - b.close_price) / b.close_price) * 100.0, 6) AS spread_pct,
            CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP) AS last_updated_at
        FROM alpaca a
        INNER JOIN binance b
            ON a.base_currency = b.base_currency AND a.trade_date = b.trade_date
        WHERE b.close_price > 0
        """
        run_athena_query(athena, sql_spread, output_s3, f"4.4 Spread [{q_start} -> {q_end})")

    print("HOÀN TẤT KHỞI TẠO TẦNG GOLD!")


if __name__ == "__main__":
    main()
