"""
Dual-Exchange Realtime WebSocket Consumer for AWS ECS Fargate.
Streams 1-minute bars from:
  1. Binance Public Combined Kline Stream (`@kline_1m`, free, no API key required)
  2. Alpaca Crypto Data WebSocket (`v1beta3/crypto/us`, bars `T='b'` and late updates `T='u'`)

Flushes validated bars periodically as Parquet files to S3 landing prefix
(`s3://<CLOUD_S3_BUCKET>/<RT_BRONZE_PREFIX>/dt=YYYY-MM-DD/...`) for Single-Writer Convergence.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import io
import json
import logging
import os
import signal
from typing import Any, Dict, List, Optional, Tuple
import uuid

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import websockets

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("ws_consumer")

KNOWN_QUOTE_CURRENCIES = [
    "FDUSD",
    "USDT",
    "USDC",
    "BUSD",
    "TUSD",
    "USDD",
    "USD",
    "BTC",
    "ETH",
    "BNB",
    "EUR",
    "DAI",
]

RT_ARROW_SCHEMA = pa.schema([
    pa.field("exchange", pa.string()),
    pa.field("raw_symbol", pa.string()),
    pa.field("timestamp", pa.timestamp("us", tz="UTC")),
    pa.field("open", pa.float64()),
    pa.field("high", pa.float64()),
    pa.field("low", pa.float64()),
    pa.field("close", pa.float64()),
    pa.field("volume", pa.float64()),
    pa.field("trade_count", pa.int64()),
    pa.field("source", pa.string()),
    pa.field("priority", pa.int32()),
    pa.field("base_currency", pa.string()),
    pa.field("quote_currency", pa.string()),
    pa.field("canonical_symbol", pa.string()),
    pa.field("batch_id", pa.string()),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
])


def split_binance_symbol(raw_symbol: str) -> Tuple[str, str, str]:
    """Splits Binance concatenated symbol (e.g., BTCUSDT) into (base, quote, canonical)."""
    s = raw_symbol.strip().upper()
    for quote in KNOWN_QUOTE_CURRENCIES:
        if s.endswith(quote) and len(s) > len(quote):
            base = s[: -len(quote)]
            return base, quote, f"{base}-{quote}"
    return s, "UNKNOWN", f"{s}-UNKNOWN"


def split_alpaca_symbol(raw_symbol: str) -> Tuple[str, str, str]:
    """Normalizes Alpaca symbol (e.g., BTC/USD -> BTC_USD) and splits currencies."""
    s = raw_symbol.strip().upper()
    delim = "/" if "/" in s else ("_" if "_" in s else "-")
    if delim in s:
        parts = [p for p in s.split(delim) if p]
        if len(parts) >= 2:
            base, quote = parts[0], parts[1]
            return base, quote, f"{base}-{quote}"
    return s, "USD", f"{s}-USD"


def is_valid_ohlcv(
    open_v: float,
    high_v: float,
    low_v: float,
    close_v: float,
    vol_v: float,
    trade_count_v: Optional[int],
) -> bool:
    """Enforces 7-rule OHLCV mathematical sanity + non-negative trade_count."""
    if open_v <= 0.0 or high_v <= 0.0 or low_v <= 0.0 or close_v <= 0.0:
        return False
    if vol_v < 0.0:
        return False
    if trade_count_v is not None and trade_count_v < 0:
        return False
    if high_v < low_v or high_v < open_v or high_v < close_v:
        return False
    if low_v > open_v or low_v > close_v:
        return False
    return True


def parse_binance_kline_message(
    payload: Dict[str, Any],
    batch_id: Optional[str] = None,
    ingested_at: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """
    Parses a Binance combined stream `@kline_1m` event.
    Emits a normalized bar ONLY when the 1-minute candle is closed (`k['x'] is True`).
    """
    data = payload.get("data", payload)
    if data.get("e") != "kline":
        return None
    k = data.get("k")
    if not isinstance(k, dict) or k.get("x") is not True:
        return None

    raw_symbol = str(data.get("s") or k.get("s") or "").strip().upper()
    if not raw_symbol:
        return None

    open_v = float(k["o"])
    high_v = float(k["h"])
    low_v = float(k["l"])
    close_v = float(k["c"])
    vol_v = float(k["v"])
    trade_count_v = int(k.get("n", 0))

    if not is_valid_ohlcv(open_v, high_v, low_v, close_v, vol_v, trade_count_v):
        return None

    ts = datetime.fromtimestamp(float(k["t"]) / 1000.0, tz=timezone.utc)
    base, quote, canonical = split_binance_symbol(raw_symbol)
    now_utc = ingested_at or datetime.now(timezone.utc)

    return {
        "exchange": "binance",
        "raw_symbol": raw_symbol,
        "timestamp": ts,
        "open": open_v,
        "high": high_v,
        "low": low_v,
        "close": close_v,
        "volume": vol_v,
        "trade_count": trade_count_v,
        "source": "realtime",
        "priority": 1,
        "base_currency": base,
        "quote_currency": quote,
        "canonical_symbol": canonical,
        "batch_id": batch_id or str(uuid.uuid4()),
        "ingested_at": now_utc,
    }


def parse_alpaca_bar_message(
    item: Dict[str, Any],
    batch_id: Optional[str] = None,
    ingested_at: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """
    Parses an Alpaca Crypto WebSocket bar event (`T='b'` preliminary or `T='u'` correction).
    Formats `raw_symbol` with underscore (`BTC/USD` -> `BTC_USD`) to match Local Silver.
    """
    msg_type = item.get("T")
    if msg_type not in ("b", "u"):
        return None

    sym = str(item.get("S") or "").strip().upper()
    if not sym:
        return None
    raw_symbol = sym.replace("/", "_")

    open_v = float(item["o"])
    high_v = float(item["h"])
    low_v = float(item["l"])
    close_v = float(item["c"])
    vol_v = float(item["v"])
    trade_count_v = int(item["n"]) if item.get("n") is not None else 0

    if not is_valid_ohlcv(open_v, high_v, low_v, close_v, vol_v, trade_count_v):
        return None

    ts_raw = str(item["t"]).replace("Z", "+00:00")
    ts = datetime.fromisoformat(ts_raw)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    else:
        ts = ts.astimezone(timezone.utc)

    base, quote, canonical = split_alpaca_symbol(raw_symbol)
    source = "correction" if msg_type == "u" else "realtime"
    priority = 3 if msg_type == "u" else 1
    now_utc = ingested_at or datetime.now(timezone.utc)

    return {
        "exchange": "alpaca",
        "raw_symbol": raw_symbol,
        "timestamp": ts,
        "open": open_v,
        "high": high_v,
        "low": low_v,
        "close": close_v,
        "volume": vol_v,
        "trade_count": trade_count_v,
        "source": source,
        "priority": priority,
        "base_currency": base,
        "quote_currency": quote,
        "canonical_symbol": canonical,
        "batch_id": batch_id or str(uuid.uuid4()),
        "ingested_at": now_utc,
    }


def rows_to_parquet_bytes(rows: List[Dict[str, Any]]) -> bytes:
    """Serializes normalized bar dicts into Snappy-compressed Parquet bytes."""
    table = pa.Table.from_pylist(rows, schema=RT_ARROW_SCHEMA)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


class S3LandingBuffer:
    """Thread/async-safe in-memory buffer that flushes Parquet batches to S3."""

    def __init__(self, bucket: str, prefix: str, region: str) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.s3 = boto3.client("s3", region_name=region)
        self._lock = asyncio.Lock()
        self._rows: List[Dict[str, Any]] = []

    async def add(self, row: Dict[str, Any]) -> None:
        async with self._lock:
            self._rows.append(row)

    async def flush(self) -> int:
        async with self._lock:
            if not self._rows:
                return 0
            batch = self._rows
            self._rows = []

        now_utc = datetime.now(timezone.utc)
        batch_id = str(uuid.uuid4())
        for row in batch:
            row["batch_id"] = batch_id

        payload = rows_to_parquet_bytes(batch)
        s3_key = (
            f"{self.prefix}/dt={now_utc.strftime('%Y-%m-%d')}/"
            f"rt_{now_utc.strftime('%Y%m%dT%H%M%SZ')}_{batch_id[:8]}.parquet"
        )
        await asyncio.to_thread(
            self.s3.put_object,
            Bucket=self.bucket,
            Key=s3_key,
            Body=payload,
        )
        logger.info("Flushed %d realtime bars -> s3://%s/%s", len(batch), self.bucket, s3_key)
        return len(batch)


async def run_binance_stream(
    symbols: List[str],
    buffer: S3LandingBuffer,
    stop_event: asyncio.Event,
) -> None:
    if not symbols:
        logger.info("BINANCE_WS_SYMBOLS is empty; skipping Binance WebSocket.")
        return

    streams = "/".join(f"{s.strip().lower()}@kline_1m" for s in symbols if s.strip())
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"
    backoff = 1

    while not stop_event.is_set():
        try:
            logger.info("Connecting to Binance WebSocket (%d symbols)...", len(symbols))
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                backoff = 1
                logger.info("Connected to Binance WebSocket.")
                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    row = parse_binance_kline_message(json.loads(raw_msg))
                    if row is not None:
                        await buffer.add(row)
        except Exception as exc:
            if stop_event.is_set():
                break
            logger.warning("Binance WebSocket error (%s); reconnecting in %ds...", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def run_alpaca_stream(
    symbols: List[str],
    api_key: str,
    secret_key: str,
    buffer: S3LandingBuffer,
    stop_event: asyncio.Event,
) -> None:
    if not api_key or not secret_key or not symbols:
        logger.info("Alpaca keys or symbols missing; skipping Alpaca WebSocket.")
        return

    url = os.getenv("ALPACA_WS_URL", "wss://stream.data.alpaca.markets/v1beta3/crypto/us")
    backoff = 1

    while not stop_event.is_set():
        try:
            logger.info("Connecting to Alpaca Crypto WebSocket (%d symbols)...", len(symbols))
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                backoff = 1
                await ws.send(json.dumps({"action": "auth", "key": api_key, "secret": secret_key}))
                await ws.send(json.dumps({
                    "action": "subscribe",
                    "bars": symbols,
                    "updatedBars": symbols,
                }))
                logger.info("Subscribed to Alpaca Crypto WebSocket.")
                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    events = json.loads(raw_msg)
                    if isinstance(events, dict):
                        events = [events]
                    for item in events:
                        row = parse_alpaca_bar_message(item)
                        if row is not None:
                            await buffer.add(row)
        except Exception as exc:
            if stop_event.is_set():
                break
            logger.warning("Alpaca WebSocket error (%s); reconnecting in %ds...", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def periodic_flush_loop(
    buffer: S3LandingBuffer,
    interval_sec: int,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
        except asyncio.TimeoutError:
            pass
        try:
            await buffer.flush()
        except Exception as exc:
            logger.error("Failed to flush realtime batch to S3: %s", exc)


async def main() -> None:
    bucket = os.environ["CLOUD_S3_BUCKET"]
    prefix = os.getenv("RT_BRONZE_PREFIX", "bronze/rt_bars_landing")
    region = os.getenv("AWS_REGION", "ap-southeast-2")
    flush_interval = int(os.getenv("FLUSH_INTERVAL_SEC", "60"))

    binance_symbols = [s.strip() for s in os.getenv("BINANCE_WS_SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",") if s.strip()]
    alpaca_symbols = [s.strip() for s in os.getenv("ALPACA_WS_SYMBOLS", "BTC/USD,ETH/USD,SOL/USD,USDT/USD,USDC/USD").split(",") if s.strip()]
    alpaca_key = os.getenv("APCA_API_KEY_ID", "").strip()
    alpaca_secret = os.getenv("APCA_API_SECRET_KEY", "").strip()

    buffer = S3LandingBuffer(bucket=bucket, prefix=prefix, region=region)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    tasks = [
        asyncio.create_task(run_binance_stream(binance_symbols, buffer, stop_event)),
        asyncio.create_task(run_alpaca_stream(alpaca_symbols, alpaca_key, alpaca_secret, buffer, stop_event)),
        asyncio.create_task(periodic_flush_loop(buffer, flush_interval, stop_event)),
    ]
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
