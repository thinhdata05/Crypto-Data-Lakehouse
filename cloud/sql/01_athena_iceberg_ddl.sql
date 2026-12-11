-- ==============================================================================
-- AWS Athena / Glue Data Catalog 2-Level Apache Iceberg DDL (Phase 2 Cloud)
-- Target Region: ap-southeast-2 (or configured AWS Region)
-- Replace ALL occurrences of `project-crypto-hybrid-lakehouse` with your actual S3 bucket name
-- before running statements sequentially in Amazon Athena Query Editor (Engine v3).
--
-- Naming alignment with Local Lakehouse (`lakehouse.*`):
--   - Local `lakehouse.ops`    -> Cloud `crypto_ops`
--   - Local `lakehouse.bronze` -> Cloud `crypto_bronze` (`rt_bars`)
--   - Local `lakehouse.silver` -> Cloud `crypto_silver` (`bars` - exact 16-col schema)
--   - Cloud exclusive `gold`   -> Cloud `crypto_gold` (4 tables + 7 semantic views)
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- 1. Create Databases (2-Level Namespaces in AWS Glue Data Catalog)
-- ------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS crypto_ops
LOCATION 's3://project-crypto-hybrid-lakehouse/ops/';

CREATE DATABASE IF NOT EXISTS crypto_bronze
LOCATION 's3://project-crypto-hybrid-lakehouse/bronze/';

CREATE DATABASE IF NOT EXISTS crypto_silver
LOCATION 's3://project-crypto-hybrid-lakehouse/silver/';

CREATE DATABASE IF NOT EXISTS crypto_gold
LOCATION 's3://project-crypto-hybrid-lakehouse/gold/';

-- ------------------------------------------------------------------------------
-- 2. Control Plane (`crypto_ops`)
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS crypto_ops.ingestion_manifest (
    source_file string,
    exchange string,
    raw_symbol string,
    batch_id string,
    file_hash string,
    record_count bigint,
    min_timestamp timestamp,
    max_timestamp timestamp,
    status string,
    processed_at timestamp
)
PARTITIONED BY (day(processed_at))
LOCATION 's3://project-crypto-hybrid-lakehouse/ops/ingestion_manifest/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

CREATE TABLE IF NOT EXISTS crypto_ops.pipeline_audit (
    run_id string,
    dag_id string,
    step_name string,
    status string,
    records_processed bigint,
    details string,
    created_at timestamp
)
PARTITIONED BY (day(created_at))
LOCATION 's3://project-crypto-hybrid-lakehouse/ops/pipeline_audit/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

-- ------------------------------------------------------------------------------
-- 3. Bronze Layer (`crypto_bronze.rt_bars`) — Dual WebSocket Realtime Bars
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS crypto_bronze.rt_bars (
    exchange string,
    raw_symbol string,
    timestamp timestamp,
    open double,
    high double,
    low double,
    close double,
    volume double,
    trade_count bigint,
    source string,
    priority int,
    base_currency string,
    quote_currency string,
    canonical_symbol string,
    batch_id string,
    ingested_at timestamp
)
PARTITIONED BY (day(timestamp))
LOCATION 's3://project-crypto-hybrid-lakehouse/bronze/rt_bars/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

-- ------------------------------------------------------------------------------
-- 4. Silver Layer (`crypto_silver.bars`) — Converged Single Source of Truth
--    Matches Local `lakehouse.silver.bars` 16-column contract identically.
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS crypto_silver.bars (
    exchange string,
    raw_symbol string,
    timestamp timestamp,
    open double,
    high double,
    low double,
    close double,
    volume double,
    trade_count bigint,
    source string,
    priority int,
    base_currency string,
    quote_currency string,
    canonical_symbol string,
    batch_id string,
    ingested_at timestamp
)
PARTITIONED BY (day(timestamp))
LOCATION 's3://project-crypto-hybrid-lakehouse/silver/bars/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

-- ------------------------------------------------------------------------------
-- 5. Gold Layer (`crypto_gold`) — Materialized Dimensions & Daily Aggregates
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS crypto_gold.dim_symbol (
    exchange string,
    raw_symbol string,
    canonical_symbol string,
    base_currency string,
    quote_currency string,
    is_active boolean,
    updated_at timestamp
)
LOCATION 's3://project-crypto-hybrid-lakehouse/gold/dim_symbol/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

CREATE TABLE IF NOT EXISTS crypto_gold.dim_date (
    trade_date date,
    year int,
    quarter int,
    month int,
    day_of_month int,
    day_of_week int,
    is_weekend boolean
)
LOCATION 's3://project-crypto-hybrid-lakehouse/gold/dim_date/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

CREATE TABLE IF NOT EXISTS crypto_gold.agg_daily_crypto_ohlcv (
    exchange string,
    canonical_symbol string,
    base_currency string,
    quote_currency string,
    trade_date date,
    open_price double,
    high_price double,
    low_price double,
    close_price double,
    total_volume double,
    total_trades bigint,
    minute_bars_count bigint,
    last_updated_at timestamp
)
PARTITIONED BY (trade_date)
LOCATION 's3://project-crypto-hybrid-lakehouse/gold/agg_daily_crypto_ohlcv/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

CREATE TABLE IF NOT EXISTS crypto_gold.agg_daily_cross_exchange_spread (
    base_currency string,
    trade_date date,
    alpaca_close double,
    alpaca_volume double,
    binance_close double,
    binance_volume double,
    spread_abs double,
    spread_pct double,
    last_updated_at timestamp
)
PARTITIONED BY (trade_date)
LOCATION 's3://project-crypto-hybrid-lakehouse/gold/agg_daily_cross_exchange_spread/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

-- ------------------------------------------------------------------------------
-- 6. Gold Layer (`crypto_gold`) — 7 Semantic Analytical Serving Views
-- ------------------------------------------------------------------------------

-- View 1: Daily Aggregated OHLCV Serving View
CREATE OR REPLACE VIEW crypto_gold.v_daily_crypto_ohlcv AS
SELECT
    exchange,
    canonical_symbol,
    base_currency,
    quote_currency,
    trade_date,
    open_price,
    high_price,
    low_price,
    close_price,
    total_volume,
    total_trades,
    minute_bars_count,
    last_updated_at
FROM crypto_gold.agg_daily_crypto_ohlcv;

-- View 2: Hourly Aggregated OHLCV Rollup per Exchange (from converged Silver)
CREATE OR REPLACE VIEW crypto_gold.v_hourly_crypto_ohlcv AS
SELECT
    exchange,
    canonical_symbol,
    base_currency,
    quote_currency,
    date_trunc('hour', timestamp) AS trade_hour,
    min_by(open, timestamp) AS open_price,
    max(high) AS high_price,
    min(low) AS low_price,
    max_by(close, timestamp) AS close_price,
    sum(volume) AS total_volume,
    sum(trade_count) AS total_trades,
    count(*) AS minute_bars_count
FROM crypto_silver.bars
GROUP BY exchange, canonical_symbol, base_currency, quote_currency, date_trunc('hour', timestamp);

-- View 3: Daily Cross-Exchange Comparison View
CREATE OR REPLACE VIEW crypto_gold.v_cross_exchange_daily_spread AS
SELECT
    base_currency,
    trade_date,
    alpaca_close,
    alpaca_volume,
    binance_close,
    binance_volume,
    spread_abs,
    spread_pct,
    last_updated_at
FROM crypto_gold.agg_daily_cross_exchange_spread;

-- View 4: Backwards Compatibility Alias for Daily Cross Exchange
CREATE OR REPLACE VIEW crypto_gold.v_cross_exchange_comparison AS
SELECT *
FROM crypto_gold.v_cross_exchange_daily_spread;

-- View 5: Pipeline Audit Summary (Control Plane)
CREATE OR REPLACE VIEW crypto_gold.v_pipeline_audit_summary AS
SELECT
    dag_id,
    step_name,
    status,
    count(*) AS run_count,
    sum(records_processed) AS total_records_processed,
    max(created_at) AS last_run_at
FROM crypto_ops.pipeline_audit
GROUP BY dag_id, step_name, status;

-- View 6: Fiat & Stablecoin Reference Rates (USDT-USD, USDC-USD Peg Monitoring)
CREATE OR REPLACE VIEW crypto_gold.v_fiat_stablecoin_rates AS
SELECT
    timestamp,
    exchange,
    raw_symbol,
    canonical_symbol,
    base_currency AS stablecoin,
    quote_currency AS fiat,
    close AS rate_to_usd,
    volume,
    trade_count,
    ingested_at AS last_updated_at
FROM crypto_silver.bars
WHERE canonical_symbol IN ('USDT-USD', 'USDC-USD');

-- View 7: Daily Normalized Cross-Exchange Spread (Adjusted by USDT/USD FX Rate)
CREATE OR REPLACE VIEW crypto_gold.v_daily_cross_exchange_normalized_spread AS
SELECT
    s.base_currency,
    s.trade_date,
    s.alpaca_close AS alpaca_close_usd,
    s.alpaca_volume,
    s.binance_close AS binance_close_raw,
    s.binance_volume,
    coalesce(r.rate_to_usd, 1.0) AS usdt_rate_to_usd,
    round(s.binance_close * coalesce(r.rate_to_usd, 1.0), 4) AS binance_close_usd_adjusted,
    round(s.alpaca_close - (s.binance_close * coalesce(r.rate_to_usd, 1.0)), 4) AS normalized_spread_abs,
    round(((s.alpaca_close - (s.binance_close * coalesce(r.rate_to_usd, 1.0))) / (s.binance_close * coalesce(r.rate_to_usd, 1.0))) * 100, 4) AS normalized_spread_pct,
    s.last_updated_at
FROM crypto_gold.agg_daily_cross_exchange_spread s
LEFT JOIN (
    SELECT
        trade_date,
        close_price AS rate_to_usd
    FROM crypto_gold.agg_daily_crypto_ohlcv
    WHERE canonical_symbol = 'USDT-USD'
) r
    ON r.trade_date = s.trade_date;
