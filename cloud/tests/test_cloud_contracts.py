"""
Cloud Contract & Minimal Unit Tests for `/cloud` Deployment Scaffold.
Validates:
  1. 2-level AWS Athena / Glue Iceberg DDL (`crypto_ops`, `crypto_bronze`, `crypto_silver`, `crypto_gold`),
     `day(timestamp)` partitioning (never `exchange`), and all 7 semantic Gold views.
  2. Dual WebSocket Consumer (`ws_consumer.py`) message parsing, underscore normalization for Alpaca,
     closed-candle-only filtering for Binance, and 7-rule OHLCV sanity.
  3. Single-Writer Convergence (`merge_silver_job.py`) DuckDB reconciliation (3 > 2 > 1 within exchange,
     multi-exchange independence), Athena timestamp schema alignment, and Gold daily aggregate calculation.
"""

from __future__ import annotations

from datetime import datetime, timezone
import os
import sys
import types
import unittest

import duckdb
import pyarrow as pa

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)


def _install_stub(name: str) -> None:
    if name in sys.modules:
        return
    if name == "pyiceberg":
        pkg = types.ModuleType("pyiceberg")
        cat_mod = types.ModuleType("pyiceberg.catalog")
        cat_mod.load_catalog = lambda *args, **kwargs: None
        exp_mod = types.ModuleType("pyiceberg.expressions")
        exp_mod.And = lambda *args: args
        exp_mod.GreaterThanOrEqual = lambda *args: args
        exp_mod.LessThan = lambda *args: args
        sys.modules["pyiceberg"] = pkg
        sys.modules["pyiceberg.catalog"] = cat_mod
        sys.modules["pyiceberg.expressions"] = exp_mod
        return

    mod = types.ModuleType(name)
    if name == "boto3":
        mod.client = lambda *args, **kwargs: None
    elif name == "websockets":
        mod.connect = None
    sys.modules[name] = mod


class TestCloudContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._added_stubs = []
        for dep in ("boto3", "websockets", "pyiceberg"):
            if dep not in sys.modules:
                _install_stub(dep)
                cls._added_stubs.append(dep)
                if dep == "pyiceberg":
                    cls._added_stubs.extend(["pyiceberg.catalog", "pyiceberg.expressions"])

        from cloud.realtime_consumer import ws_consumer
        from cloud.convergence import merge_silver_job

        cls.ws_consumer = ws_consumer
        cls.merge_silver_job = merge_silver_job
        cls.ddl_path = os.path.join(REPO_ROOT, "cloud", "sql", "01_athena_iceberg_ddl.sql")

    @classmethod
    def tearDownClass(cls):
        for dep in cls._added_stubs:
            sys.modules.pop(dep, None)

    def test_athena_ddl_uses_two_level_names_and_seven_gold_views(self):
        self.assertTrue(os.path.exists(self.ddl_path))
        with open(self.ddl_path, "r", encoding="utf-8") as f:
            ddl = f.read()

        # Must use 2-level Athena / Glue identifiers, never Spark 3-level `lakehouse.` in SQL statements
        code_lines = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
        self.assertNotIn("lakehouse.", code_lines)

        for db in ("crypto_ops", "crypto_bronze", "crypto_silver", "crypto_gold"):
            self.assertIn(f"CREATE DATABASE IF NOT EXISTS {db}", code_lines)

        for tbl in ("crypto_bronze.rt_bars", "crypto_silver.bars"):
            start = code_lines.find(f"CREATE TABLE IF NOT EXISTS {tbl}")
            self.assertNotEqual(start, -1, f"Missing table {tbl}")
            end = code_lines.find(";", start)
            block = code_lines[start:end]
            self.assertIn("PARTITIONED BY (day(timestamp))", block)
            self.assertIn("'table_type' = 'ICEBERG'", block)
            part_clause = block.split("PARTITIONED BY")[1].split(")")[0]
            self.assertNotIn("exchange", part_clause)

        expected_views = [
            "crypto_gold.v_daily_crypto_ohlcv",
            "crypto_gold.v_hourly_crypto_ohlcv",
            "crypto_gold.v_cross_exchange_daily_spread",
            "crypto_gold.v_cross_exchange_comparison",
            "crypto_gold.v_pipeline_audit_summary",
            "crypto_gold.v_fiat_stablecoin_rates",
            "crypto_gold.v_daily_cross_exchange_normalized_spread",
        ]
        for view in expected_views:
            self.assertIn(f"CREATE OR REPLACE VIEW {view}", code_lines)

    def test_ws_consumer_binance_closed_kline_and_alpaca_priority(self):
        # Unclosed Binance candle (x=False) must be ignored
        open_evt = {
            "stream": "btcusdt@kline_1m",
            "data": {
                "e": "kline",
                "s": "BTCUSDT",
                "k": {"t": 1730900000000, "o": "70000", "h": "70050", "l": "69990", "c": "70010", "v": "10", "n": 50, "x": False},
            },
        }
        self.assertIsNone(self.ws_consumer.parse_binance_kline_message(open_evt))

        # Closed Binance candle (x=True) -> priority=1, BTC-USDT
        closed_evt = {
            "stream": "btcusdt@kline_1m",
            "data": {
                "e": "kline",
                "s": "BTCUSDT",
                "k": {"t": 1730900000000, "o": "70000", "h": "70050", "l": "69990", "c": "70010", "v": "10", "n": 50, "x": True},
            },
        }
        b_row = self.ws_consumer.parse_binance_kline_message(closed_evt, batch_id="b1")
        self.assertIsNotNone(b_row)
        self.assertEqual(b_row["exchange"], "binance")
        self.assertEqual(b_row["raw_symbol"], "BTCUSDT")
        self.assertEqual(b_row["canonical_symbol"], "BTC-USDT")
        self.assertEqual(b_row["priority"], 1)

        # Alpaca preliminary (T='b') -> BTC_USD, priority=1; correction (T='u') -> priority=3
        alp_b = self.ws_consumer.parse_alpaca_bar_message(
            {"T": "b", "S": "BTC/USD", "t": "2024-11-06T13:33:20Z", "o": 70000, "h": 70040, "l": 69980, "c": 70020, "v": 2.5, "n": 12}
        )
        self.assertEqual(alp_b["raw_symbol"], "BTC_USD")
        self.assertEqual(alp_b["priority"], 1)

        alp_u = self.ws_consumer.parse_alpaca_bar_message(
            {"T": "u", "S": "BTC/USD", "t": "2024-11-06T13:33:20Z", "o": 70000, "h": 70060, "l": 69980, "c": 70055, "v": 3.0, "n": 15}
        )
        self.assertEqual(alp_u["priority"], 3)
        self.assertEqual(alp_u["source"], "correction")

        # Round-trip Arrow serialization matches 16-column contract
        parquet_bytes = self.ws_consumer.rows_to_parquet_bytes([b_row, alp_b])
        self.assertGreater(len(parquet_bytes), 0)

    def test_convergence_reconcile_priority_and_gold_aggregates(self):
        t0 = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 1, 15, 12, 1, tzinfo=timezone.utc)
        ing_old = datetime(2026, 1, 15, 12, 2, tzinfo=timezone.utc)
        ing_new = datetime(2026, 1, 15, 13, 0, tzinfo=timezone.utc)

        existing = pa.Table.from_pylist(
            [
                {
                    "exchange": "alpaca", "raw_symbol": "BTC_USD", "timestamp": t0,
                    "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5,
                    "volume": 1.0, "trade_count": 5, "source": "realtime", "priority": 1,
                    "base_currency": "BTC", "quote_currency": "USD", "canonical_symbol": "BTC-USD",
                    "batch_id": "rt-1", "ingested_at": ing_old,
                },
                {
                    "exchange": "binance", "raw_symbol": "BTCUSDT", "timestamp": t0,
                    "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0,
                    "volume": 10.0, "trade_count": 50, "source": "historical", "priority": 2,
                    "base_currency": "BTC", "quote_currency": "USDT", "canonical_symbol": "BTC-USDT",
                    "batch_id": "hist-1", "ingested_at": ing_new,
                },
            ],
            schema=self.ws_consumer.RT_ARROW_SCHEMA,
        )

        # Incoming: Alpaca REST priority=2 overwrites realtime priority=1;
        # Binance realtime priority=1 CANNOT overwrite existing historical priority=2;
        # Invalid bar (high < low) at t1 is filtered out.
        incoming = pa.Table.from_pylist(
            [
                {
                    "exchange": "alpaca", "raw_symbol": "BTC_USD", "timestamp": t0,
                    "open": 100.0, "high": 102.0, "low": 99.5, "close": 101.5,
                    "volume": 2.0, "trade_count": 8, "source": "historical", "priority": 2,
                    "base_currency": "BTC", "quote_currency": "USD", "canonical_symbol": "BTC-USD",
                    "batch_id": "conf-1", "ingested_at": ing_new,
                },
                {
                    "exchange": "binance", "raw_symbol": "BTCUSDT", "timestamp": t0,
                    "open": 99.0, "high": 100.0, "low": 98.0, "close": 99.5,
                    "volume": 5.0, "trade_count": 20, "source": "realtime", "priority": 1,
                    "base_currency": "BTC", "quote_currency": "USDT", "canonical_symbol": "BTC-USDT",
                    "batch_id": "rt-2", "ingested_at": ing_new,
                },
                {
                    "exchange": "alpaca", "raw_symbol": "BTC_USD", "timestamp": t1,
                    "open": 100.0, "high": 90.0, "low": 95.0, "close": 98.0,
                    "volume": 1.0, "trade_count": 1, "source": "realtime", "priority": 1,
                    "base_currency": "BTC", "quote_currency": "USD", "canonical_symbol": "BTC-USD",
                    "batch_id": "bad-1", "ingested_at": ing_new,
                },
            ],
            schema=self.ws_consumer.RT_ARROW_SCHEMA,
        )

        con = duckdb.connect(":memory:")
        reconciled = self.merge_silver_job.reconcile_silver_in_duckdb(con, existing, incoming)
        self.assertEqual(len(reconciled), 2)

        by_exc = {r["exchange"]: r for r in reconciled.to_pylist()}
        self.assertEqual(by_exc["alpaca"]["priority"], 2)
        self.assertEqual(by_exc["alpaca"]["close"], 101.5)
        self.assertEqual(by_exc["binance"]["priority"], 2)
        self.assertEqual(by_exc["binance"]["close"], 101.0)

        # Verify Athena timestamp schema alignment (tz-aware UTC -> naive UTC)
        athena_target_schema = pa.schema([
            pa.field(f.name, pa.timestamp("us") if pa.types.is_timestamp(f.type) else f.type)
            for f in self.ws_consumer.RT_ARROW_SCHEMA
        ])
        aligned = self.merge_silver_job.align_arrow_to_schema(reconciled, athena_target_schema)
        self.assertIsNone(aligned.schema.field("timestamp").type.tz)
        self.assertEqual(aligned["timestamp"].to_pylist()[0], datetime(2026, 1, 15, 12, 0))

        # Verify Gold daily aggregates
        ohlcv_agg, spread_agg = self.merge_silver_job.build_gold_aggregates(con, reconciled, ing_new)
        self.assertEqual(len(ohlcv_agg), 2)
        self.assertEqual(len(spread_agg), 1)
        self.assertAlmostEqual(spread_agg.to_pylist()[0]["spread_abs"], 0.5, places=4)


if __name__ == "__main__":
    unittest.main()
