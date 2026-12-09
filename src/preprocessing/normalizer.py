"""
Module chuẩn hóa mã giao dịch (symbol), thời gian (timestamp)
và định nghĩa các quy tắc kiểm định dữ liệu nến OHLCV.
Khóa nghiệp vụ chính: (exchange, raw_symbol, timestamp).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import pyarrow as pa

# Mốc thời gian tối thiểu theo chuẩn kiến trúc
HISTORICAL_CUTOFF_UTC = datetime(2021, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

# Hằng số ưu tiên trong cùng sàn giao dịch (3 > 2 > 1)
INITIAL_REALTIME_PRIORITY = 1
HISTORICAL_PRIORITY = 2
UPDATED_REALTIME_PRIORITY = 3

SOURCE_TO_PRIORITY_MAP: Dict[str, int] = {
    "realtime": INITIAL_REALTIME_PRIORITY,
    "initial_realtime": INITIAL_REALTIME_PRIORITY,
    "ws_preliminary": INITIAL_REALTIME_PRIORITY,
    "b": INITIAL_REALTIME_PRIORITY,
    "historical": HISTORICAL_PRIORITY,
    "incremental": HISTORICAL_PRIORITY,
    "rest": HISTORICAL_PRIORITY,
    "updated_realtime": UPDATED_REALTIME_PRIORITY,
    "ws_updated": UPDATED_REALTIME_PRIORITY,
    "correction": UPDATED_REALTIME_PRIORITY,
    "u": UPDATED_REALTIME_PRIORITY,
}

SOURCE_TO_PRIORITY_SQL_CASE = """
CAST(
    CASE
        WHEN LOWER(TRIM(COALESCE(source, ''))) IN ('updated_realtime', 'ws_updated', 'correction', 'u') THEN 3
        WHEN LOWER(TRIM(COALESCE(source, ''))) IN ('realtime', 'initial_realtime', 'ws_preliminary', 'b') THEN 1
        ELSE 2
    END AS INTEGER
)
""".strip()


def resolve_priority_from_source(
    source: Optional[str],
    explicit_priority: Optional[int] = None,
) -> int:
    """Xác định độ ưu tiên nội bộ sàn (3 > 2 > 1) từ nguồn dữ liệu."""
    if explicit_priority is not None and explicit_priority in (
        INITIAL_REALTIME_PRIORITY,
        HISTORICAL_PRIORITY,
        UPDATED_REALTIME_PRIORITY,
    ):
        return int(explicit_priority)
    if not source:
        return HISTORICAL_PRIORITY
    key = str(source).strip().lower()
    return SOURCE_TO_PRIORITY_MAP.get(key, HISTORICAL_PRIORITY)


# Danh mục các đồng tiền báo giá phổ biến (sắp xếp theo độ dài giảm dần)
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

# Danh sách cột dữ liệu chuẩn hóa
CANONICAL_PREPROCESSED_COLUMNS = [
    "exchange",
    "raw_symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trade_count",
    "source",
    "base_currency",
    "quote_currency",
    "canonical_symbol",
    "batch_id",
]

# Lược đồ PyArrow cho file tiền xử lý canonical
CANONICAL_PREPROCESSED_ARROW_SCHEMA = pa.schema([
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
    pa.field("base_currency", pa.string()),
    pa.field("quote_currency", pa.string()),
    pa.field("canonical_symbol", pa.string()),
    pa.field("batch_id", pa.string()),
])


def clean_raw_symbol(raw_symbol: str) -> str:
    """Làm sạch tiền tố phân vùng (ví dụ 'symbol=') và khoảng trắng thừa."""
    if not raw_symbol:
        raise ValueError("Raw symbol không được để trống.")
    s = str(raw_symbol).strip().upper()
    if s.startswith("SYMBOL="):
        s = s.replace("SYMBOL=", "")
    return s


def split_alpaca_symbol(raw_symbol: str) -> Tuple[str, str, str]:
    """Tách mã Alpaca thành (base_currency, quote_currency, canonical_symbol)."""
    s = clean_raw_symbol(raw_symbol)
    delimiter = "/" if "/" in s else ("_" if "_" in s else "-")

    if delimiter in s:
        parts = [p for p in s.split(delimiter) if p]
        if len(parts) >= 2:
            base, quote = parts[0], parts[1]
            return base, quote, f"{base}-{quote}"

    return s, "USD", f"{s}-USD"


def split_binance_symbol(raw_symbol: str) -> Tuple[str, str, str]:
    """Tách mã Binance viết liền thành (base_currency, quote_currency, canonical_symbol)."""
    s = clean_raw_symbol(raw_symbol)

    for delim in ("_", "/", "-"):
        if delim in s:
            parts = [p for p in s.split(delim) if p]
            if len(parts) >= 2:
                base, quote = parts[0], parts[1]
                return base, quote, f"{base}-{quote}"

    for quote in KNOWN_QUOTE_CURRENCIES:
        if s.endswith(quote) and len(s) > len(quote):
            base = s[: -len(quote)]
            return base, quote, f"{base}-{quote}"

    return s, "UNKNOWN", f"{s}-UNKNOWN"


def normalize_timestamp(raw_ts: Any) -> datetime:
    """Quy đổi các định dạng thời gian về kiểu datetime UTC."""
    if raw_ts is None:
        raise ValueError("Timestamp không được null.")

    if isinstance(raw_ts, datetime):
        if raw_ts.tzinfo is None:
            return raw_ts.replace(tzinfo=timezone.utc)
        return raw_ts.astimezone(timezone.utc)

    if isinstance(raw_ts, str):
        cleaned = raw_ts.replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(cleaned)
            if dt.tzinfo is None:
                return dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            pass

    if isinstance(raw_ts, (int, float)):
        if raw_ts > 1e16:
            sec = raw_ts / 1e9
        elif raw_ts > 1e13:
            sec = raw_ts / 1e6
        elif raw_ts > 1e10:
            sec = raw_ts / 1e3
        else:
            sec = float(raw_ts)

        return datetime.fromtimestamp(sec, tz=timezone.utc)

    if hasattr(raw_ts, "to_pydatetime"):
        dt = raw_ts.to_pydatetime()
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    raise ValueError(f"Không hỗ trợ định dạng timestamp: {type(raw_ts)}: {raw_ts}")


def validate_ohlcv_record(
    open_val: float,
    high_val: float,
    low_val: float,
    close_val: float,
    volume_val: float,
    trade_count_val: Optional[int] = 0,
) -> Tuple[bool, Optional[str]]:
    """Kiểm tra tính hợp lệ logic của một nến OHLCV."""
    if any(v is None for v in (open_val, high_val, low_val, close_val, volume_val)):
        return False, "Null value in core price/volume fields"

    if open_val <= 0 or close_val <= 0 or high_val <= 0 or low_val <= 0:
        return False, "Non-positive price encountered"

    if volume_val < 0:
        return False, "Negative volume encountered"

    if trade_count_val is not None and trade_count_val < 0:
        return False, "Negative trade count encountered"

    if high_val < low_val:
        return False, f"High ({high_val}) cannot be lower than Low ({low_val})"

    if open_val > high_val or close_val > high_val:
        return False, "Open or Close exceeds High"

    if open_val < low_val or close_val < low_val:
        return False, "Open or Close is below Low"

    return True, None


# Biểu thức SQL kiểm tra 7 quy tắc hợp lệ của nến OHLCV
OHLCV_SANITY_SQL_PREDICATE = """
    open > 0.0 AND high > 0.0 AND low > 0.0 AND close > 0.0
    AND volume >= 0.0
    AND (trade_count IS NULL OR trade_count >= 0)
    AND high >= low
    AND high >= open
    AND high >= close
    AND low <= open
    AND low <= close
    AND open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL 
    AND close IS NOT NULL AND volume IS NOT NULL
""".strip()

OHLCV_VIOLATION_SQL_PREDICATE = """
    high < low
    OR high < open
    OR high < close
    OR low > open
    OR low > close
    OR open <= 0.0
    OR high <= 0.0
    OR low <= 0.0
    OR close <= 0.0
    OR volume < 0.0
    OR (trade_count IS NOT NULL AND trade_count < 0)
    OR open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL OR volume IS NULL
""".strip()

# Thứ bậc ưu tiên cặp đồng tiền báo giá
BINANCE_PREFERRED_QUOTE_ORDER = ["USDT", "USDC", "USD", "BTC", "ETH", "BNB"]
ALPACA_PREFERRED_QUOTE_ORDER = ["USD", "USDT", "USDC"]


def resolve_preferred_quote_symbols(
    raw_symbols: List[str],
    exchange: str = "binance",
) -> Set[str]:
    """Chọn lọc đúng 1 cặp tiền báo giá ưu tiên cho mỗi tài sản cơ sở trên từng sàn."""
    from collections import defaultdict

    split_fn = split_alpaca_symbol if exchange.lower() == "alpaca" else split_binance_symbol
    order = ALPACA_PREFERRED_QUOTE_ORDER if exchange.lower() == "alpaca" else BINANCE_PREFERRED_QUOTE_ORDER

    base_map = defaultdict(list)
    for raw_sym in set(raw_symbols):
        clean_sym = clean_raw_symbol(raw_sym)
        base, quote, _ = split_fn(clean_sym)
        rank = order.index(quote) if quote in order else len(order) + 1
        base_map[base].append((rank, raw_sym))

    selected = set()
    for base, candidates in base_map.items():
        candidates.sort(key=lambda x: x[0])
        selected.add(candidates[0][1])

    return selected
