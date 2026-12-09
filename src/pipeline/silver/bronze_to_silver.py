"""
Luồng chuyển đổi dữ liệu: Bronze Iceberg -> Silver Iceberg (PyIceberg + DuckDB).
Làm sạch, kiểm định 7 quy tắc OHLCV, gán ưu tiên (3 > 2 > 1) và khử trùng lặp
theo khóa (exchange, raw_symbol, timestamp) với streaming theo Tháng qua DuckDB.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gc
import os
import sys
import time
import uuid

import duckdb
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThan

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../..")))
from src.preprocessing.normalizer import (
    OHLCV_SANITY_SQL_PREDICATE,
    SOURCE_TO_PRIORITY_SQL_CASE,
)
from src.utils.manifest_tracker import record_manifest_batch


def _to_arrow_table(duck_rel) -> pa.Table:
    if hasattr(duck_rel, "to_arrow_table"):
        return duck_rel.to_arrow_table()
    return duck_rel.fetch_arrow_table()


def transform_bronze_batch_to_silver(duck_con: duckdb.DuckDBPyConnection, arr: pa.Table) -> pa.Table:
    """Làm sạch, gán ưu tiên 3 > 2 > 1, kiểm tra 7 quy tắc OHLCV và khử trùng lặp."""
    has_priority_col = "priority" in arr.schema.names
    priority_expr = (
        f"COALESCE(CAST(priority AS INTEGER), {SOURCE_TO_PRIORITY_SQL_CASE})"
        if has_priority_col
        else SOURCE_TO_PRIORITY_SQL_CASE
    )

    duck_con.register("arr_input", arr)
    rel = duck_con.execute(f"""
        WITH ranked AS (
            SELECT
                exchange,
                raw_symbol,
                timestamp,
                open,
                high,
                low,
                close,
                volume,
                trade_count,
                source,
                {priority_expr} AS priority,
                base_currency,
                quote_currency,
                canonical_symbol,
                batch_id,
                ingested_at
            FROM arr_input
            WHERE {OHLCV_SANITY_SQL_PREDICATE}
        )
        SELECT *
        FROM ranked
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY exchange, raw_symbol, timestamp
            ORDER BY priority DESC, ingested_at DESC
        ) = 1
        ORDER BY timestamp, exchange, raw_symbol
    """)
    res = _to_arrow_table(rel)
    try:
        duck_con.unregister("arr_input")
    except Exception:
        pass
    return res


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Chuyển đổi dữ liệu từ Bronze sang Silver Iceberg")
    parser.add_argument("--source-table", default="bronze.crypto_bars", help="Bảng nguồn Bronze")
    parser.add_argument("--target-table", default="silver.bars", help="Bảng đích Silver")
    parser.add_argument("--batch-id", default=None, help="Mã định danh đợt xử lý")
    parser.add_argument("--force-overwrite", action="store_true", help="Ghi đè lại các tháng đã có trong Silver")
    return parser.parse_args()


def get_catalog():
    # Khởi tạo kết nối PyIceberg Catalog
    rest_uri = os.getenv("ICEBERG_REST_URI", "http://rest:8181")
    s3_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "admin")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "password")

    return load_catalog(
        "lakehouse",
        **{
            "type": "rest",
            "uri": rest_uri,
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": s3_access_key,
            "s3.secret-access-key": s3_secret_key,
        },
    )


def generate_monthly_windows(start_year: int = 2021, end_year: int | None = None) -> list[tuple[str, str, str]]:
    """Tạo danh sách cửa sổ tháng [(nhãn, bắt đầu, kết thúc), ...] từ start_year đến end_year."""
    if end_year is None:
        end_year = datetime.now(timezone.utc).year
    windows = []
    for yr in range(start_year, end_year + 1):
        for mo in range(1, 13):
            start_iso = f"{yr}-{mo:02d}-01T00:00:00+00:00"
            if mo == 12:
                end_iso = f"{yr + 1}-01-01T00:00:00+00:00"
            else:
                end_iso = f"{yr}-{mo + 1:02d}-01T00:00:00+00:00"
            windows.append((f"{yr}-{mo:02d}", start_iso, end_iso))
    return windows


def main() -> None:
    args = parse_args()
    source_table_name = args.source_table
    if source_table_name.startswith("lakehouse."):
        source_table_name = source_table_name[len("lakehouse."):]

    target_table_name = args.target_table
    if target_table_name.startswith("lakehouse."):
        target_table_name = target_table_name[len("lakehouse."):]

    batch_id = args.batch_id or str(uuid.uuid4())

    print(f"[{datetime.now(timezone.utc).isoformat()}] Bắt đầu làm sạch Bronze -> Silver...")
    print(f"Bảng nguồn Bronze: {source_table_name}")
    print(f"Bảng đích Silver: {target_table_name}")

    catalog = get_catalog()
    source_tbl = catalog.load_table(source_table_name)
    target_tbl = catalog.load_table(target_table_name)
    target_schema = target_tbl.schema().as_arrow()

    windows = generate_monthly_windows(2021, datetime.now(timezone.utc).year)
    duck_con = duckdb.connect()
    duck_con.execute("SET memory_limit='1GB'")
    duck_con.execute("SET threads=4")
    total_cleansed = 0
    t_start = time.time()

    symbol_stats: dict[tuple[str, str], dict] = {}

    for idx, (w_label, w_start, w_end) in enumerate(windows, 1):
        t0 = time.time()
        window_filter = And(
            GreaterThanOrEqual("timestamp", w_start),
            LessThan("timestamp", w_end),
        )

        # Kiểm tra dữ liệu đã tồn tại trong Silver hay chưa
        write_filter = (
            And(window_filter, EqualTo("batch_id", args.batch_id))
            if args.batch_id
            else window_filter
        )
        try:
            existing_arr = target_tbl.scan(
                row_filter=write_filter,
                selected_fields=("raw_symbol",),
            ).to_arrow()
            existing_count = len(existing_arr)
            del existing_arr
        except Exception:
            existing_count = 0

        # Bỏ qua tháng đã xử lý nếu không có cờ force-overwrite
        if existing_count > 0 and not args.force_overwrite:
            total_cleansed += existing_count
            print(
                f"[{idx}/{len(windows)}: {w_label}] Bỏ qua {existing_count:,} dòng đã có trong Silver "
                f"(Tổng tích lũy: {total_cleansed:,})"
            )
            continue

        row_filter = (
            And(window_filter, EqualTo("batch_id", args.batch_id))
            if args.batch_id
            else window_filter
        )

        arr = source_tbl.scan(row_filter=row_filter).to_arrow()
        raw_count = len(arr)
        if raw_count == 0:
            del arr
            continue

        clean_arr = transform_bronze_batch_to_silver(duck_con, arr)
        del arr
        gc.collect()

        clean_count = len(clean_arr)
        dropped_count = raw_count - clean_count
        clean_arr = clean_arr.cast(target_schema)

        # Thống kê số lượng dòng theo symbol để lưu manifest
        duck_con.register("win_clean", clean_arr)
        sym_rows = duck_con.execute(
            "SELECT exchange, raw_symbol, COUNT(*) AS cnt, MIN(timestamp) AS min_ts, MAX(timestamp) AS max_ts "
            "FROM win_clean GROUP BY exchange, raw_symbol"
        ).fetchall()
        duck_con.unregister("win_clean")
        for exc, r_sym, cnt, min_ts, max_ts in sym_rows:
            key = (exc, r_sym)
            if key not in symbol_stats:
                symbol_stats[key] = {"count": cnt, "min_ts": min_ts, "max_ts": max_ts}
            else:
                symbol_stats[key]["count"] += cnt
                if min_ts < symbol_stats[key]["min_ts"]:
                    symbol_stats[key]["min_ts"] = min_ts
                if max_ts > symbol_stats[key]["max_ts"]:
                    symbol_stats[key]["max_ts"] = max_ts

        # Ghi đè (khi chạy lại) hoặc nạp thêm mới
        if existing_count > 0:
            target_tbl.overwrite(clean_arr, overwrite_filter=write_filter)
            action_desc = "Ghi đè"
        else:
            target_tbl.append(clean_arr)
            action_desc = "Nạp mới"

        total_cleansed += clean_count
        elapsed = time.time() - t0
        drop_msg = f" (đã lọc {dropped_count:,} dòng lỗi/trùng)" if dropped_count > 0 else ""
        print(
            f"[{idx}/{len(windows)}: {w_label}] {action_desc} {clean_count:,} dòng "
            f"trên {len(sym_rows)} mã trong {elapsed:.1f}s{drop_msg} (Tổng tích lũy: {total_cleansed:,})"
        )

        del clean_arr
        gc.collect()
        pa.default_memory_pool().release_unused()

    # Ghi nhận checkpoint vào ops.ingestion_manifest
    if symbol_stats:
        now_utc = datetime.now(timezone.utc)
        manifest_entries = [
            {
                "source_file": f"silver/{exc}/{r_sym}",
                "exchange": exc,
                "raw_symbol": r_sym,
                "batch_id": batch_id,
                "file_hash": f"silver_{exc}_{r_sym}_{st['count']}",
                "record_count": st["count"],
                "min_timestamp": st["min_ts"],
                "max_timestamp": st["max_ts"],
                "status": "PROCESSED_SILVER",
                "processed_at": now_utc,
            }
            for (exc, r_sym), st in sorted(symbol_stats.items())
        ]
        record_manifest_batch(catalog, manifest_entries)

    total_elapsed = time.time() - t_start
    print(
        f"\n[{datetime.now(timezone.utc).isoformat()}] Hoàn tất làm sạch và ghi {total_cleansed:,} dòng "
        f"vào Silver trong {total_elapsed:.1f}s ({total_cleansed / max(total_elapsed, 1):,.0f} dòng/s)."
    )

    # Ghi nhận kết quả vào ops.pipeline_audit
    if total_cleansed > 0:
        try:
            audit_table = catalog.load_table("ops.pipeline_audit")
            now_utc = datetime.now(timezone.utc)
            audit_record = pa.Table.from_pydict(
                {
                    "run_id": [batch_id],
                    "dag_id": ["lakehouse_historical_backfill"],
                    "step_name": ["bronze_to_silver"],
                    "status": ["SUCCESS"],
                    "records_processed": [total_cleansed],
                    "details": [
                        f"Làm sạch & khử trùng lặp {total_cleansed:,} dòng vào {target_table_name} trong {total_elapsed:.1f}s"
                    ],
                    "created_at": [now_utc],
                },
                schema=audit_table.schema().as_arrow(),
            )
            audit_table.append(audit_record)
            print(f"Đã ghi nhận kiểm toán SUCCESS vào lakehouse.ops.pipeline_audit cho batch {batch_id}.")
        except Exception as e:
            print(f"Cảnh báo: Không thể ghi nhật ký audit: {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
