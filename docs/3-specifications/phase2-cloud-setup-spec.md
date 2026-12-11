# Đặc Tả Kiến Trúc Phase 2: Thiết Lập Hạ Tầng AWS Cloud & Hội Tụ Single-Writer

> [!IMPORTANT]
> **Phân tách ranh giới Local Producer vs. Cloud Deployment Scaffold**:
> - Phân hệ Local (`src/`, `airflow/`, `sql/`) chỉ đóng vai trò **Lightweight Producer** (kết thúc tại `lakehouse.silver.bars` $\to$ xuất bản lát cắt Parquet và `_manifest.json` vào `confirmed/`), **không** chứa bảng Gold và **không** mở giao dịch ghi vào AWS Glue Catalog.
> - Mã nguồn triển khai tối giản cho phân hệ AWS Cloud được tách riêng hoàn toàn trong thư mục [`cloud/`](../../cloud/README.md) gồm: DDL 2 cấp cho Amazon Athena ([`cloud/sql/01_athena_iceberg_ddl.sql`](../../cloud/sql/01_athena_iceberg_ddl.sql)), Dual WebSocket Consumer ([`cloud/realtime_consumer/ws_consumer.py`](../../cloud/realtime_consumer/ws_consumer.py)), Single-Writer Lambda Convergence ([`cloud/convergence/merge_silver_job.py`](../../cloud/convergence/merge_silver_job.py)), và bộ test hợp đồng ([`cloud/tests/test_cloud_contracts.py`](../../cloud/tests/test_cloud_contracts.py)).
> - **Region triển khai mục tiêu:** `Asia Pacific (Sydney) — ap-southeast-2` (toàn bộ S3, Glue, Athena Engine v3, ECR, ECS Fargate, Lambda, EventBridge phải nằm trên cùng một Region).

> **Phạm vi đặc tả**: Thiết kế hạ tầng AWS S3 & Lifecycle Rules, chính sách IAM Least-Privilege, kiến trúc ECS Fargate WebSocket + AWS Lambda Container Image Single-Writer Convergence, và bộ DDL 2 cấp (`crypto_ops`, `crypto_bronze`, `crypto_silver`, `crypto_gold`) cho 8 bảng Iceberg cùng 7 Gold Analytical Views trên Amazon Athena.

---

## 1. Mục Tiêu & Mô Hình Dịch Vụ Đám Mây (Target Cloud Architecture)

Mô hình **Option 1 — 2 Medallion Song Song Hội Tụ Tại Cloud Silver (`crypto_silver.bars`)**:

```text
[LOCAL MACHINE: Lightweight Producer]                 [AWS CLOUD INFRASTRUCTURE — ap-southeast-2]
raw/ ─► staging/canonical/                            S3: s3://<TEN_BUCKET>/confirmed/ (TTL 7 days)
     ─► lakehouse.bronze.crypto_bars                                │
     ─► lakehouse.silver.bars                                       │ EventBridge wildcard:
(Dừng tại silver.bars, KHÔNG tạo Gold)                              │ confirmed/*_manifest.json
       │                                                            ▼
       ▼                                              Single-Writer Convergence Service
publish_confirmed_parquet ── (IAM: User 1) ──────────►  AWS Lambda Container Image
(SHA-256 verify + CLOUD_AWS_ENDPOINT_URL)               (cloud/convergence/merge_silver_job.py)
                                                                    ▲
   WS Alpaca (T='b','u') + WS Binance (@kline_1m)                   │ Drain landing Parquets
       └─► ECS Fargate (ws_consumer.py) ──► S3 bronze/rt_bars_landing/
                                                                    │
                                                                    ▼ (Single Writer)
                                              AWS Glue Data Catalog (Apache Iceberg v2)
                                                ├─ crypto_ops.{ingestion_manifest, pipeline_audit}
                                                ├─ crypto_bronze.rt_bars
                                                ├─ crypto_silver.bars  (16 cột, day(timestamp))
                                                └─ crypto_gold.{dim_*, agg_daily_*}
                                                                    │
                                                                    ▼
                                              Amazon Athena Engine v3 (7 Gold Semantic Views)
```

---

## 2. Thiết Kế Hạ Tầng AWS S3 & Vòng Đời Lưu Trữ (Cost-Optimized Lifecycle Rules)

### A. Cấu Trúc Prefix Trên S3 Bucket (`s3://<TEN_BUCKET>/`)

```text
s3://<TEN_BUCKET>/
├── confirmed/                   # Tầng đệm nhận lát cắt Parquet từ Local (batch_id=*/_manifest.json)
├── athena-results/              # Kết quả truy vấn tạm của Amazon Athena Query Editor
├── ops/                         # Control Plane (crypto_ops): ingestion_manifest/, pipeline_audit/
├── bronze/
│   ├── rt_bars_landing/         # Vùng đệm landing Parquet từ ECS Fargate (60s/lần), Lambda hút và dọn
│   └── rt_bars/                 # Bảng Iceberg crypto_bronze.rt_bars (Append-Only)
├── silver/
│   └── bars/                    # BẢNG HỘI TỤ CHÍNH crypto_silver.bars (Single Writer)
└── gold/                        # Single Source of Truth cho tầng phân tích (crypto_gold)
    ├── dim_symbol/
    ├── dim_date/
    ├── agg_daily_crypto_ohlcv/
    └── agg_daily_cross_exchange_spread/
```

### B. AWS S3 Lifecycle Rules

1. **Prefix `confirmed/` (TTL 7 ngày)**:
   - *Nguyên tắc*: Khi file Parquet và `_manifest.json` được Local đẩy lên, AWS Lambda Convergence kiểm tra SHA-256 và hợp nhất vào `crypto_silver.bars` ngay sau khi EventBridge kích hoạt.
   - *Hành động*: Tự động xóa object sau **7 ngày** (`Expiration: 7 days`).
2. **Prefix `silver/` & `bronze/rt_bars/` (Chuyển S3 Standard-IA sau 30 ngày)**:
   - Dữ liệu Parquet phân vùng theo `day(timestamp)` lưu ở `S3 Standard` trong 30 ngày gần nhất, chuyển sang `S3 Standard-Infrequent Access (IA)` sau **30 ngày**.
   - *Lưu ý chi phí*: S3 Standard-IA tính phí tối thiểu **128 KB/object** và tối thiểu **30 ngày lưu trữ**; cần chạy Iceberg compaction & `expire_snapshots` định kỳ để tránh lưu file nhỏ trên IA.
3. **Prefix `athena-results/` (TTL 7 ngày)**:
   - Tự động xóa file CSV/metadata kết quả truy vấn tạm của Athena sau **7 ngày** để tránh phình dung lượng.

---

## 3. Chính Sách Bảo Mật IAM Phân Quyền Tối Thiểu (Least Privilege)

Hệ thống phân tách nghiêm ngặt giữa quyền ghi vùng đệm của Local và quyền ghi Catalog/Iceberg trên Cloud:

### A. IAM User 1: `local-confirmed-publisher` (`LocalConfirmedPublisherPolicy`)

- **Mục đích**: Cho phép máy Local ghi lát cắt Parquet + `_manifest.json` vào `confirmed/` và **đọc ngược lại object để kiểm tra kích thước + mã băm SHA-256** (theo đúng logic xác thực hai chiều trong [`src/pipeline/incremental/publish_confirmed_parquet.py`](../../src/pipeline/incremental/publish_confirmed_parquet.py)).
- **Tuyệt đối cấm**: Không có quyền ghi vào `bronze/`, `silver/`, `gold/`, không có quyền xóa object hay can thiệp vào AWS Glue / Athena.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowLocalPublishConfirmedParquet",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:GetObject",
        "s3:AbortMultipartUpload",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::YOUR_BUCKET_NAME",
        "arn:aws:s3:::YOUR_BUCKET_NAME/confirmed/*"
      ]
    },
    {
      "Sid": "DenyCatalogAndDelete",
      "Effect": "Deny",
      "Action": [
        "glue:*",
        "athena:*",
        "s3:DeleteObject"
      ],
      "Resource": "*"
    }
  ]
}
```

- **Yêu cầu cấu hình `.env` phía Local:**
  ```env
  CLOUD_UPLOAD_CONFIRMED=true
  CLOUD_CONFIRMED_S3_URI=s3://<TEN_BUCKET>/confirmed
  CLOUD_AWS_ACCESS_KEY_ID=<ACCESS_KEY_ID>
  CLOUD_AWS_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY>
  CLOUD_AWS_REGION=ap-southeast-2
  CLOUD_AWS_ENDPOINT_URL=https://s3.ap-southeast-2.amazonaws.com
  ```
  *(Bắt buộc khai báo `CLOUD_AWS_ENDPOINT_URL` đúng Region; nếu để trống, `publish_confirmed_parquet.py` sẽ fallback về `http://minio:9000`. Nếu dùng tài khoản sandbox/AWS Organizations bị SCP chặn tạo IAM Access Key dài hạn, sử dụng Temporary Credentials kèm `CLOUD_AWS_SESSION_TOKEN`).*

### B. IAM Role 2: `cloud_silver_writer` (`CloudSilverWriterPolicy`) & `ecsTaskExecutionRole`

- **`cloud_silver_writer`** dùng chung cho **ECS Task Role** và **Lambda Execution Role** (Trust Policy cấp cho cả `ecs-tasks.amazonaws.com` và `lambda.amazonaws.com`):
  ```json
  {
    "Version": "2012-10-17",
    "Statement": [
      {
        "Sid": "AllowLakehouseS3ReadWrite",
        "Effect": "Allow",
        "Action": [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
          "s3:AbortMultipartUpload"
        ],
        "Resource": [
          "arn:aws:s3:::YOUR_BUCKET_NAME",
          "arn:aws:s3:::YOUR_BUCKET_NAME/*"
        ]
      },
      {
        "Sid": "AllowGlueCatalogAccess",
        "Effect": "Allow",
        "Action": [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:CreateDatabase",
          "glue:GetTable",
          "glue:GetTables",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetPartitions",
          "glue:BatchCreatePartition"
        ],
        "Resource": "*"
      },
      {
        "Sid": "AllowCloudWatchLogs",
        "Effect": "Allow",
        "Action": [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ],
        "Resource": "*"
      }
    ]
  }
  ```
- **Tách riêng `ecsTaskExecutionRole` cho ECS Fargate:** Khi tạo ECS Task Definition, gắn `ecsTaskExecutionRole` làm **Task Execution Role** (để ECS agent có quyền kéo Docker image từ Amazon ECR và đẩy log), còn `cloud_silver_writer` gắn làm **Task Role**.

---

## 4. Dịch Vụ Triển Khai Cloud & Ghi Chú Kỹ Thuật (`cloud/`)

### A. Dual-Exchange Realtime Consumer (`cloud/realtime_consumer/ws_consumer.py` trên AWS ECS Fargate)

- Chạy dưới dạng AWS ECS Fargate Task (`0.5 vCPU`, `1 GB RAM`, `Public IP = Turned on`) kết nối đồng thời **2 luồng WebSocket**:
  1. **Binance Public Combined Kline Stream** (`wss://stream.binance.com:9443/stream?streams=btcusdt@kline_1m/...` — miễn phí, không cần API key).
  2. **Alpaca Crypto WebSocket** (`wss://stream.data.alpaca.markets/v1beta3/crypto/us` — subscribe cả `bars` và `updatedBars`; tự bỏ qua nếu chưa cấu hình `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY`).
- **Quy tắc chuẩn hóa bắt buộc trong `ws_consumer.py`:**
  - Giải mã gói tin JSON lồng nhau của **Binance WebSocket (`@kline_1m`)**:
    ```json
    {
      "e": "kline",
      "E": 1730900060000,
      "s": "BTCUSDT",
      "k": {
        "t": 1730900000000,
        "o": "70010.00",
        "h": "70060.00",
        "l": "69960.00",
        "c": "70030.00",
        "v": "35.120",
        "n": 520,
        "x": true
      }
    }
    ```
    Chỉ thu nhận khi nến 1 phút đã đóng (`k["x"] == True`), ánh xạ `k["t"]` (ms) sang `timestamp` UTC, gán `exchange="binance"`, `source="realtime"`, `priority=1`.
  - Với **Alpaca**: xử lý cả nến sơ bộ (`T="b"` $\to$ `source="realtime"`, `priority=1`) lẫn nến đính chính trễ (`T="u"` $\to$ `source="correction"`, `priority=3`), chuẩn hóa `raw_symbol` dạng gạch dưới (`BTC/USD` $\to$ `BTC_USD`) khớp 100% với khóa `(exchange, raw_symbol, timestamp)` từ `confirmed/`.
  - Kiểm định 7 quy tắc OHLCV ngay trước khi gom buffer, sau mỗi `FLUSH_INTERVAL_SEC` (`60` giây) đẩy file Parquet Snappy vào **`s3://<TEN_BUCKET>/bronze/rt_bars_landing/dt=YYYY-MM-DD/`** (không ghi trực tiếp vào Iceberg nhằm bảo toàn tuyệt đối kiến trúc Single Writer).

### B. Cloud Silver Single-Writer Convergence (`cloud/convergence/merge_silver_job.py` trên AWS Lambda)

- Đóng gói bằng **AWS Lambda Container Image** ([`cloud/convergence/Dockerfile`](../../cloud/convergence/Dockerfile), Python 3.11 + `duckdb` + `pyarrow` + `pyiceberg[glue,s3fs]`, Memory `1024 MB`, Timeout `2 phút`) vì bộ thư viện vượt giới hạn 250 MB của Lambda ZIP/Layer.
- **Cơ chế kích hoạt (Amazon EventBridge):**
  - **Rule 1 (S3 Object Created):** Dùng `wildcard` để **chỉ** kích hoạt đúng tệp commit `_manifest.json` (tuyệt đối không dùng mảng `[prefix, suffix]` vì EventBridge hiểu là `OR`):
    ```json
    {
      "source": ["aws.s3"],
      "detail-type": ["Object Created"],
      "detail": {
        "bucket": { "name": ["YOUR_BUCKET_NAME"] },
        "object": {
          "key": [{ "wildcard": "confirmed/*_manifest.json" }]
        }
      }
    }
    ```
  - **Rule 2 (Tùy chọn — Schedule `rate(5 minutes)`):** Gửi payload `{}` để Lambda định kỳ hút file từ `bronze/rt_bars_landing/` vào `crypto_bronze.rt_bars` và hợp nhất vào `crypto_silver.bars` giữa các chu kỳ 1 giờ của Local.
- **Quy trình xử lý bên trong `merge_silver_job.py`:**
  1. Đọc `_manifest.json`, xác thực mã băm **SHA-256** từng file `.parquet` trong `confirmed/` trước khi nạp.
  2. Hút các file landing trong `bronze/rt_bars_landing/`, append bất biến vào `crypto_bronze.rt_bars`, sau đó xóa object landing đã xử lý.
  3. Lọc 7 quy tắc OHLCV, tính biên ngày UTC `[day_start, day_end)`, đọc `crypto_silver.bars` đúng trong các phân vùng ngày đó và khử trùng lặp in-memory bằng DuckDB (`PARTITION BY exchange, raw_symbol, timestamp ORDER BY priority DESC, ingested_at DESC`).
  4. Gọi `align_arrow_to_schema()` cho từng bảng đầu vào trước khi `pa.concat_tables` (tránh lệch nhãn `timestamp[us, tz=Etc/UTC]` vs `UTC`) và đồng nhất với `timestamp` UTC không timezone của Athena Iceberg DDL, ép `SET TimeZone = 'UTC'` + `os.environ["TZ"] = "UTC"` (kèm `pytz` trong Docker image), dùng `.fetch_arrow_table()` của DuckDB, rồi ghi đè nguyên tử các phân vùng ngày bị ảnh hưởng vào `crypto_silver.bars`.
  5. Cập nhật lại các ngày bị ảnh hưởng trong `crypto_gold.agg_daily_crypto_ohlcv` và `crypto_gold.agg_daily_cross_exchange_spread`, đồng thời ghi log kết quả vào `crypto_ops.pipeline_audit`.

### C. Cold Bootstrap 1 Lần Duy Nhất Lên Cloud

- Dữ liệu lịch sử đã làm sạch trong Local `lakehouse.silver.bars` (`102,721,041` dòng / `2,060` file Parquet theo ngày thực tế đã đối soát) được Cold Bootstrap 1 lần duy nhất lên Cloud `crypto_silver.bars` qua `cloud/convergence/cold_bootstrap.py`.
- Tầng Gold (`crypto_gold.agg_daily_crypto_ohlcv` và `agg_daily_cross_exchange_spread`) được khởi tạo ban đầu qua `cloud/convergence/bootstrap_gold_athena.py` theo từng quý (24 quý từ 2021–2026) để tránh giới hạn tối đa 100 open partition writers của Amazon Athena.
- Giao diện khai thác Cloud đặt tại `cloud/dashboard/` (Streamlit + PyAthena + Glue Metadata + 3D MDX Cube Engine).

---

## 5. Quy Ước Tên 2 Cấp & DDL 7 Gold Analytical Views Trên Amazon Athena

### A. Quy Ước Tên Database & Bảng (Local Spark 3 Cấp vs. AWS Glue/Athena 2 Cấp)

Trên **Amazon Athena / AWS Glue Data Catalog**, catalog mặc định là `AwsDataCatalog` nên toàn bộ truy vấn sử dụng định danh **2 cấp `<database>.<table>`** (bỏ tiền tố `lakehouse.` của Spark Local), đặt tiền tố `crypto_*` để tránh trùng tên trong tài khoản AWS dùng chung:

| Tầng | Local (Spark / Iceberg REST) | Cloud (AWS Glue / Amazon Athena) | Partition Spec (Athena) |
| :--- | :--- | :--- | :--- |
| **Control Plane** | `lakehouse.ops.ingestion_manifest`<br>`lakehouse.ops.pipeline_audit` | `crypto_ops.ingestion_manifest`<br>`crypto_ops.pipeline_audit` | `day(processed_at)`<br>`day(created_at)` |
| **Bronze** | `lakehouse.bronze.crypto_bars` | `crypto_bronze.rt_bars` | `day(timestamp)` |
| **Silver** | `lakehouse.silver.bars` | `crypto_silver.bars` | `day(timestamp)` |
| **Gold (Tables)** | *(Không có ở Local)* | `crypto_gold.dim_symbol`, `dim_date`,<br>`agg_daily_crypto_ohlcv`, `agg_daily_cross_exchange_spread` | `trade_date` *(cho 2 bảng `agg_daily_*`)* |
| **Gold (Views)** | *(Không có ở Local)* | **7 Views** dưới đây | — |

> **Single Source of Truth cho toàn bộ DDL 4 Database + 8 Bảng Iceberg + 7 Views:** Xem tệp thực thi chuẩn tại [`cloud/sql/01_athena_iceberg_ddl.sql`](../../cloud/sql/01_athena_iceberg_ddl.sql) *(chú ý: Athena Iceberg bắt buộc dùng `PARTITIONED BY (day(timestamp))` và `'table_type' = 'ICEBERG'`, không dùng `days(timestamp)` của Spark)*.

### B. DDL 7 Gold Analytical Views (Chuẩn 2 Cấp Chạy Trực Tiếp Trên Amazon Athena Engine v3)

```sql
-- ==============================================================================
-- Cloud Gold Analytics & Reporting Views (Amazon Athena Engine v3 — 2-Level DDL)
-- Database: crypto_gold
-- ==============================================================================

-- 1. Daily Aggregated OHLCV Serving View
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

-- 2. Hourly Aggregated OHLCV Rollup per Exchange (Backed by converged Cloud Silver)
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

-- 3. Daily Cross-Exchange Comparison View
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

-- 4. Backwards Compatibility Alias for Daily Cross Exchange
CREATE OR REPLACE VIEW crypto_gold.v_cross_exchange_comparison AS
SELECT *
FROM crypto_gold.v_cross_exchange_daily_spread;

-- 5. Pipeline Audit Summary (Backed by Control Plane crypto_ops.pipeline_audit)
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

-- 6. Fiat & Stablecoin Reference Rates (USDT-USD, USDC-USD Peg Monitoring)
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

-- 7. Daily Normalized Cross-Exchange Spread (Adjusted by USDT/USD FX Rate)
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
```
