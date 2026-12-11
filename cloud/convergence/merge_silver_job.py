"""
Single-Writer Convergence Service (AWS Lambda + EventBridge).

Triggered by:
  1. Amazon EventBridge S3 Object Created (`confirmed/*_manifest.json`)
  2. Scheduled EventBridge trigger (e.g., every 5 min) to drain `bronze/rt_bars_landing/`

Workflow:
  1. Verifies SHA-256 checksums of confirmed Parquet slices from `_manifest.json`.
  2. Drains any newly landed WebSocket Parquet files from `RT_BRONZE_PREFIX` into `crypto_bronze.rt_bars`.
  3. Validates 7-rule OHLCV sanity, assigns dynamic priority (3 > 2 > 1), and reconciles
     with existing `crypto_silver.bars` strictly within affected UTC day partitions.
  4. Refreshes `crypto_gold.agg_daily_crypto_ohlcv` and `crypto_gold.agg_daily_cross_exchange_spread`
     for affected dates, and logs telemetry to `crypto_ops.pipeline_audit`.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import io
import json
import logging
import os
from typing import Any, Dict, List, Optional, Tuple
import uuid

import boto3
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("merge_silver_job")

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

SOURCE_TO_PRIORITY_SQL_CASE = """
CAST(
    CASE
        WHEN LOWER(TRIM(COALESCE(source, ''))) IN ('updated_realtime', 'ws_updated', 'correction', 'u') THEN 3
        WHEN LOWER(TRIM(COALESCE(source, ''))) IN ('realtime', 'initial_realtime', 'ws_preliminary', 'b') THEN 1
        ELSE 2
    END AS INTEGER
)
""".strip()


def compute_partition_day_bounds(
    min_ts: datetime,
    max_ts: datetime,
) -> Tuple[datetime, datetime]:
    """Expands [min_ts, max_ts] to UTC day boundaries [day_start, day_end)."""
    if min_ts.tzinfo is None:
        min_ts = min_ts.replace(tzinfo=timezone.utc)
    if max_ts.tzinfo is None:
        max_ts = max_ts.replace(tzinfo=timezone.utc)
    day_start = min_ts.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = (
        max_ts.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        + timedelta(days=1)
    )
    return day_start, day_end


def align_arrow_to_schema(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """
    Aligns column order, nullability, and timestamp/type representations to target Iceberg schema.
    Handles Athena Iceberg `timestamp` (UTC naive) vs PyArrow `timestamp[us, tz=UTC]`.
    """
    columns = []
    for field in target_schema:
        col = table[field.name]
        if pa.types.is_timestamp(field.type) and pa.types.is_timestamp(col.type):
            if field.type.tz is None and col.type.tz is not None:
                # Convert tz-aware timestamp to UTC, then drop tz metadata for Athena Iceberg `timestamp`
                col = pc.cast(col, pa.timestamp(field.type.unit, tz="UTC")).cast(field.type, safe=False)
            elif field.type.tz is not None and col.type.tz is None:
                col = pc.assume_timezone(col, "UTC").cast(field.type)
            elif col.type != field.type:
                col = col.cast(field.type)
        elif col.type != field.type:
            col = col.cast(field.type)
        columns.append(col)
    return pa.Table.from_arrays(columns, schema=target_schema)


def reconcile_silver_in_duckdb(
    duck_con: duckdb.DuckDBPyConnection,
    existing_arr: Optional[pa.Table],
    incoming_arr: pa.Table,
) -> pa.Table:
    """
    Pure in-memory DuckDB reconciliation enforcing:
      1. 7-rule OHLCV sanity + non-negative trade_count
      2. Dynamic intra-exchange priority (3 > 2 > 1)
      3. Multi-exchange independence via (exchange, raw_symbol, timestamp)
      4. Tie-break by ingested_at DESC (incoming wins ties)
    """
    duck_con.register("incoming_src", incoming_arr)
    incoming_clean = duck_con.execute(
        f"""
        SELECT
            exchange,
            raw_symbol,
            CAST(timestamp AS TIMESTAMPTZ) AS timestamp,
            CAST(open AS DOUBLE) AS open,
            CAST(high AS DOUBLE) AS high,
            CAST(low AS DOUBLE) AS low,
            CAST(close AS DOUBLE) AS close,
            CAST(volume AS DOUBLE) AS volume,
            CAST(trade_count AS BIGINT) AS trade_count,
            source,
            COALESCE(CAST(priority AS INTEGER), {SOURCE_TO_PRIORITY_SQL_CASE}) AS priority,
            base_currency,
            quote_currency,
            canonical_symbol,
            batch_id,
            CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
        FROM incoming_src
        WHERE {OHLCV_SANITY_SQL_PREDICATE}
        """
    ).fetch_arrow_table()

    if len(incoming_clean) == 0 and existing_arr is not None:
        return existing_arr

    duck_con.register("incoming_clean", incoming_clean)

    if existing_arr is not None and len(existing_arr) > 0:
        duck_con.register("existing_silver", existing_arr)
        sql = """
            WITH combined AS (
                SELECT
                    exchange, raw_symbol,
                    CAST(timestamp AS TIMESTAMPTZ) AS timestamp,
                    open, high, low, close, volume, trade_count, source,
                    CAST(priority AS INTEGER) AS priority,
                    base_currency, quote_currency, canonical_symbol, batch_id,
                    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
                    0 AS is_existing
                FROM incoming_clean
                UNION ALL
                SELECT
                    exchange, raw_symbol,
                    CAST(timestamp AS TIMESTAMPTZ) AS timestamp,
                    open, high, low, close, volume, trade_count, source,
                    CAST(priority AS INTEGER) AS priority,
                    base_currency, quote_currency, canonical_symbol, batch_id,
                    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
                    1 AS is_existing
                FROM existing_silver
            )
            SELECT
                exchange, raw_symbol, timestamp, open, high, low, close, volume,
                trade_count, source, priority, base_currency, quote_currency,
                canonical_symbol, batch_id, ingested_at
            FROM combined
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY exchange, raw_symbol, timestamp
                ORDER BY priority DESC, ingested_at DESC, is_existing ASC
            ) = 1
            ORDER BY timestamp, exchange, raw_symbol
        """
    else:
        sql = """
            SELECT
                exchange, raw_symbol, timestamp, open, high, low, close, volume,
                trade_count, source, priority, base_currency, quote_currency,
                canonical_symbol, batch_id, ingested_at
            FROM incoming_clean
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY exchange, raw_symbol, timestamp
                ORDER BY priority DESC, ingested_at DESC
            ) = 1
            ORDER BY timestamp, exchange, raw_symbol
        """

    return duck_con.execute(sql).fetch_arrow_table()


def build_gold_aggregates(
    duck_con: duckdb.DuckDBPyConnection,
    silver_day_arr: pa.Table,
    updated_at: datetime,
) -> Tuple[pa.Table, pa.Table]:
    """
    Computes `agg_daily_crypto_ohlcv` and `agg_daily_cross_exchange_spread`
    from the reconciled `crypto_silver.bars` daily slice.
    """
    duck_con.register("silver_day", silver_day_arr)
    ts_lit = updated_at.astimezone(timezone.utc).isoformat()

    ohlcv_agg = duck_con.execute(
        f"""
        SELECT
            exchange,
            canonical_symbol,
            base_currency,
            quote_currency,
            CAST(CAST(timestamp AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS DATE) AS trade_date,
            ARG_MIN(open, timestamp) AS open_price,
            MAX(high) AS high_price,
            MIN(low) AS low_price,
            ARG_MAX(close, timestamp) AS close_price,
            SUM(volume) AS total_volume,
            COALESCE(SUM(trade_count), 0) AS total_trades,
            COUNT(*) AS minute_bars_count,
            CAST('{ts_lit}' AS TIMESTAMPTZ) AS last_updated_at
        FROM silver_day
        GROUP BY exchange, canonical_symbol, base_currency, quote_currency,
                 CAST(CAST(timestamp AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS DATE)
        """
    ).fetch_arrow_table()

    duck_con.register("ohlcv_agg", ohlcv_agg)
    spread_agg = duck_con.execute(
        f"""
        WITH alpaca AS (
            SELECT base_currency, trade_date, close_price, total_volume
            FROM ohlcv_agg
            WHERE exchange = 'alpaca'
        ),
        binance AS (
            SELECT base_currency, trade_date, close_price, total_volume
            FROM ohlcv_agg
            WHERE exchange = 'binance'
        )
        SELECT
            a.base_currency,
            a.trade_date,
            a.close_price AS alpaca_close,
            a.total_volume AS alpaca_volume,
            b.close_price AS binance_close,
            b.total_volume AS binance_volume,
            ROUND(a.close_price - b.close_price, 6) AS spread_abs,
            ROUND(((a.close_price - b.close_price) / b.close_price) * 100.0, 6) AS spread_pct,
            CAST('{ts_lit}' AS TIMESTAMPTZ) AS last_updated_at
        FROM alpaca a
        INNER JOIN binance b
            ON a.base_currency = b.base_currency AND a.trade_date = b.trade_date
        WHERE b.close_price > 0
        """
    ).fetch_arrow_table()

    return ohlcv_agg, spread_agg


def _parse_s3_uri(uri: str) -> Tuple[str, str]:
    without_scheme = uri.replace("s3://", "", 1)
    bucket, _, key = without_scheme.partition("/")
    return bucket, key


def verify_and_read_confirmed_manifest(
    s3_client: Any,
    bucket: str,
    manifest_key: str,
) -> Tuple[Dict[str, Any], List[pa.Table]]:
    """Downloads `_manifest.json`, verifies SHA-256 of every Parquet slice, and returns Arrow tables."""
    obj = s3_client.get_object(Bucket=bucket, Key=manifest_key)
    manifest = json.loads(obj["Body"].read().decode("utf-8"))

    tables: List[pa.Table] = []
    manifest_dir = manifest_key.rsplit("/", 1)[0]

    for entry in manifest.get("files", []):
        uri = entry.get("uri", "")
        if uri.startswith("s3://"):
            file_bucket, file_key = _parse_s3_uri(uri)
        else:
            file_bucket, file_key = bucket, f"{manifest_dir}/{entry['filename']}"

        raw_bytes = s3_client.get_object(Bucket=file_bucket, Key=file_key)["Body"].read()
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        expected_sha = entry.get("sha256")
        if expected_sha and actual_sha != expected_sha:
            raise ValueError(
                f"SHA-256 mismatch for s3://{file_bucket}/{file_key}: "
                f"expected={expected_sha}, actual={actual_sha}"
            )
        tables.append(pq.read_table(io.BytesIO(raw_bytes)))

    return manifest, tables


def drain_rt_landing_parquets(
    s3_client: Any,
    bucket: str,
    prefix: str,
    max_files: int = 200,
) -> Tuple[List[str], List[pa.Table]]:
    """Reads up to `max_files` newly landed WebSocket Parquet files from S3."""
    clean_prefix = prefix.strip("/") + "/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: List[str] = []
    tables: List[pa.Table] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=clean_prefix):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            if k.endswith(".parquet"):
                keys.append(k)
                body = s3_client.get_object(Bucket=bucket, Key=k)["Body"].read()
                tables.append(pq.read_table(io.BytesIO(body)))
                if len(keys) >= max_files:
                    return keys, tables
    return keys, tables


def _get_glue_catalog(region: str):
    return load_catalog(
        "glue",
        **{
            "type": "glue",
            "region_name": region,
            "s3.region": region,
        },
    )


def _format_filter_dt(dt: datetime, is_tz_aware: bool) -> str:
    utc_dt = dt.astimezone(timezone.utc)
    if is_tz_aware:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S")


def run_convergence(event: Dict[str, Any]) -> Dict[str, Any]:
    region = os.getenv("AWS_REGION", "ap-southeast-2")
    bucket = os.environ["CLOUD_S3_BUCKET"]
    rt_prefix = os.getenv("RT_BRONZE_PREFIX", "bronze/rt_bars_landing")
    db_ops = os.getenv("GLUE_DB_OPS", "crypto_ops")
    db_bronze = os.getenv("GLUE_DB_BRONZE", "crypto_bronze")
    db_silver = os.getenv("GLUE_DB_SILVER", "crypto_silver")
    db_gold = os.getenv("GLUE_DB_GOLD", "crypto_gold")

    s3 = boto3.client("s3", region_name=region)
    catalog = _get_glue_catalog(region)
    run_id = str(uuid.uuid4())
    now_utc = datetime.now(timezone.utc)

    incoming_tables: List[pa.Table] = []
    manifest_info: Optional[Dict[str, Any]] = None

    detail = event.get("detail") or {}
    obj_key = (detail.get("object") or {}).get("key", "")
    event_bucket = (detail.get("bucket") or {}).get("name") or bucket

    if obj_key:
        if not obj_key.endswith("_manifest.json"):
            logger.info("Ignoring non-manifest S3 event key: %s", obj_key)
            return {"status": "IGNORED", "key": obj_key}
        manifest_info, confirmed_tables = verify_and_read_confirmed_manifest(s3, event_bucket, obj_key)
        incoming_tables.extend(confirmed_tables)
        logger.info("Verified confirmed manifest %s (%d files)", obj_key, len(confirmed_tables))

    rt_keys, rt_tables = drain_rt_landing_parquets(s3, bucket, rt_prefix)
    if rt_tables:
        rt_combined = pa.concat_tables(rt_tables, promote_options="permissive")
        rt_tbl = catalog.load_table(f"{db_bronze}.rt_bars")
        rt_aligned = align_arrow_to_schema(rt_combined, rt_tbl.schema().as_arrow())
        rt_tbl.append(rt_aligned)
        incoming_tables.append(rt_combined)
        for k in rt_keys:
            s3.delete_object(Bucket=bucket, Key=k)
        logger.info("Appended %d realtime bars from %d files into %s.rt_bars", len(rt_combined), len(rt_keys), db_bronze)

    if not incoming_tables:
        return {"status": "NOOP", "run_id": run_id, "records_processed": 0}

    duck_con = duckdb.connect(":memory:")
    duck_con.execute("SET temp_directory='/tmp';")
    duck_con.execute("SET TimeZone = 'UTC';")

    silver_tbl = catalog.load_table(f"{db_silver}.bars")
    silver_arrow_schema = silver_tbl.schema().as_arrow()
    aligned_incoming = [align_arrow_to_schema(t, silver_arrow_schema) for t in incoming_tables]
    incoming_all = pa.concat_tables(aligned_incoming, promote_options="permissive")
    duck_con.register("inc_bounds", incoming_all)
    min_ts, max_ts = duck_con.execute(
        "SELECT MIN(CAST(timestamp AS TIMESTAMPTZ)), MAX(CAST(timestamp AS TIMESTAMPTZ)) FROM inc_bounds"
    ).fetchone()

    day_start, day_end = compute_partition_day_bounds(min_ts, max_ts)

    ts_field = silver_arrow_schema.field("timestamp")
    is_tz = pa.types.is_timestamp(ts_field.type) and ts_field.type.tz is not None

    part_filter = And(
        GreaterThanOrEqual("timestamp", _format_filter_dt(day_start, is_tz)),
        LessThan("timestamp", _format_filter_dt(day_end, is_tz)),
    )
    existing_silver = silver_tbl.scan(row_filter=part_filter).to_arrow()

    reconciled_silver = reconcile_silver_in_duckdb(duck_con, existing_silver, incoming_all)
    reconciled_aligned = align_arrow_to_schema(reconciled_silver, silver_arrow_schema)
    silver_tbl.overwrite(reconciled_aligned, overwrite_filter=part_filter)
    logger.info(
        "Converged %d rows into %s.bars for [%s, %s)",
        len(reconciled_aligned),
        db_silver,
        day_start.isoformat(),
        day_end.isoformat(),
    )

    # Refresh Gold daily aggregates for affected UTC dates
    ohlcv_agg, spread_agg = build_gold_aggregates(duck_con, reconciled_silver, now_utc)
    start_d: date = day_start.date()
    end_d: date = day_end.date()
    date_filter = And(
        GreaterThanOrEqual("trade_date", start_d.isoformat()),
        LessThan("trade_date", end_d.isoformat()),
    )

    if len(ohlcv_agg) > 0:
        gold_ohlcv_tbl = catalog.load_table(f"{db_gold}.agg_daily_crypto_ohlcv")
        gold_ohlcv_tbl.overwrite(
            align_arrow_to_schema(ohlcv_agg, gold_ohlcv_tbl.schema().as_arrow()),
            overwrite_filter=date_filter,
        )
    if len(spread_agg) > 0:
        gold_spread_tbl = catalog.load_table(f"{db_gold}.agg_daily_cross_exchange_spread")
        gold_spread_tbl.overwrite(
            align_arrow_to_schema(spread_agg, gold_spread_tbl.schema().as_arrow()),
            overwrite_filter=date_filter,
        )

    audit_tbl = catalog.load_table(f"{db_ops}.pipeline_audit")
    audit_row = pa.Table.from_pylist(
        [
            {
                "run_id": run_id,
                "dag_id": "cloud_single_writer_convergence",
                "step_name": "merge_silver_and_gold",
                "status": "SUCCESS",
                "records_processed": int(len(incoming_all)),
                "details": json.dumps({
                    "manifest_batch_id": manifest_info.get("batch_id") if manifest_info else None,
                    "rt_files_drained": len(rt_keys),
                    "window_start": day_start.isoformat(),
                    "window_end": day_end.isoformat(),
                }),
                "created_at": now_utc,
            }
        ]
    )
    audit_tbl.append(align_arrow_to_schema(audit_row, audit_tbl.schema().as_arrow()))

    return {
        "status": "SUCCESS",
        "run_id": run_id,
        "incoming_records": int(len(incoming_all)),
        "silver_partition_rows": int(len(reconciled_aligned)),
        "rt_files_drained": len(rt_keys),
    }


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    os.environ["TZ"] = "UTC"
    return run_convergence(event or {})
