# Phân Hệ AWS Cloud (Phase 2 — Single-Writer Convergence & Athena Gold)

Thư mục này chứa mã nguồn tối giản và DDL chuẩn cho tầng **AWS Cloud** theo kiến trúc **Phase 2 Hybrid (Option 1 — 2 Medallion song song hội tụ tại `crypto_silver.bars`)**, bám sát 100% hợp đồng dữ liệu của Local Producer (`lakehouse.silver.bars`).

---

## 1. Cấu Trúc Thành Phần

```text
cloud/
├── sql/
│   └── 01_athena_iceberg_ddl.sql     # DDL 2 cấp cho AWS Athena / Glue Catalog (4 DB, 8 bảng Iceberg, 7 Gold Views)
├── realtime_consumer/
│   ├── Dockerfile                    # Image chạy trên AWS ECS Fargate (0.5 vCPU, 1 GB RAM)
│   ├── requirements.txt
│   └── ws_consumer.py                # Dual WebSocket Consumer (Binance @kline_1m + Alpaca v1beta3)
├── convergence/
│   ├── Dockerfile                    # Lambda Container Image (Python 3.11 + uv + DuckDB + PyArrow + PyIceberg + pytz)
│   ├── requirements.txt
│   ├── merge_silver_job.py           # Single-Writer Lambda: verify SHA-256 confirmed/ + drain rt_bars -> crypto_silver.bars + Gold agg
│   ├── cold_bootstrap.py             # Cold Bootstrap lịch sử Local silver.bars lên AWS Glue/S3 crypto_silver.bars
│   └── bootstrap_gold_athena.py      # Nạp khởi tạo 24 quý tầng Gold trên Athena (tránh giới hạn 100 open partitions)
├── dashboard/
│   ├── .streamlit/config.toml        # Light theme (#F8FAFC / #0284C7)
│   ├── requirements.txt
│   ├── athena_client.py              # Kết nối PyAthena + AWS Glue Metadata (cache TTL)
│   ├── mdx_engine.py                 # Bộ biên dịch 3D MDX -> Athena SQL cho [CryptoGoldCube]
│   └── app.py                        # Streamlit Cloud Dashboard (Thị trường, Star Schema, 3D MDX/SQL)
└── tests/
    └── test_cloud_contracts.py       # Unit tests kiểm tra contract Cloud (DDL, WebSocket, Convergence)
```

---

## 2. Quy Ước Tên Database & Bảng Giữa Local Và Cloud

| Tầng | Local (Iceberg REST Catalog) | Cloud (AWS Glue / Amazon Athena — 2 cấp) | Ghi Chú |
| :--- | :--- | :--- | :--- |
| **Ops** | `lakehouse.ops.ingestion_manifest`<br>`lakehouse.ops.pipeline_audit` | `crypto_ops.ingestion_manifest`<br>`crypto_ops.pipeline_audit` | Dùng chung schema & partition `day(...)` |
| **Bronze** | `lakehouse.bronze.crypto_bars` | `crypto_bronze.rt_bars` | `rt_bars` lưu thêm `priority` (`1` hoặc `3`) |
| **Silver** | `lakehouse.silver.bars` | `crypto_silver.bars` | Khớp 16 cột, khóa `(exchange, raw_symbol, timestamp)`, `day(timestamp)` |
| **Gold** | *(Không tạo ở Local)* | `crypto_gold.dim_symbol`, `dim_date`,<br>`agg_daily_crypto_ohlcv`, `agg_daily_cross_exchange_spread`<br>+ **7 Views** (`v_daily_crypto_ohlcv`, `v_hourly_crypto_ohlcv`, `v_cross_exchange_daily_spread`, `v_cross_exchange_comparison`, `v_pipeline_audit_summary`, `v_fiat_stablecoin_rates`, `v_daily_cross_exchange_normalized_spread`) | Chỉ tồn tại duy nhất trên Cloud để tránh Split-Brain |

---

## 3. Các Điểm Bắt Buộc Lưu Ý Khi Triển Khai Lên AWS

1. **Cấu hình `.env` phía Local (nhớ thêm `CLOUD_AWS_ENDPOINT_URL`):**
   ```env
   CLOUD_UPLOAD_CONFIRMED=true
   CLOUD_CONFIRMED_S3_URI=s3://<TEN_BUCKET>/confirmed
   CLOUD_AWS_ACCESS_KEY_ID=<ACCESS_KEY_ID_USER_1>
   CLOUD_AWS_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY_USER_1>
   CLOUD_AWS_REGION=ap-southeast-2
   CLOUD_AWS_ENDPOINT_URL=https://s3.ap-southeast-2.amazonaws.com
   ```
   *(Nếu bỏ trống `CLOUD_AWS_ENDPOINT_URL`, `publish_confirmed_parquet.py` sẽ fallback về `http://minio:9000` thay vì đẩy lên AWS S3).*

2. **Chạy DDL trên Amazon Athena (Engine v3):**
   - Mở `cloud/sql/01_athena_iceberg_ddl.sql` (đã điền sẵn bucket mặc định `project-crypto-hybrid-lakehouse`, có thể đổi nếu dùng bucket khác), rồi chạy lần lượt từng câu lệnh trong Athena Query Editor (`ap-southeast-2`).

3. **Cold Bootstrap & Khởi tạo Gold:**
   - Chạy `cloud/convergence/cold_bootstrap.py` để đẩy dữ liệu lịch sử Local `silver.bars` lên `crypto_silver.bars` trên S3/Glue.
   - Chạy `cloud/convergence/bootstrap_gold_athena.py` để nạp 24 quý vào `agg_daily_crypto_ohlcv` và `agg_daily_cross_exchange_spread` (chia theo quý để không vượt trần 100 open partitions của Athena).

3. **EventBridge Rule kích hoạt Lambda (`merge_silver_job.lambda_handler`):**
   - Dùng `wildcard` để chỉ trigger đúng file `_manifest.json` (tránh trigger nhầm file `.parquet`):
     ```json
     {
       "source": ["aws.s3"],
       "detail-type": ["Object Created"],
       "detail": {
         "bucket": { "name": ["<TEN_BUCKET>"] },
         "object": {
           "key": [{ "wildcard": "confirmed/*_manifest.json" }]
         }
       }
     }
     ```
   - Có thể gắn thêm 1 rule định kỳ (ví dụ `rate(5 minutes)`) gửi `{}` vào Lambda để gộp dữ liệu WebSocket trong `bronze/rt_bars_landing/` ngay cả khi chưa tới chu kỳ 1 giờ của Local.

4. **ECS Fargate Role & Lambda:**
   - Gắn `ecsTaskExecutionRole` cho **Task Execution Role** (để kéo image từ ECR) và gắn `cloud_silver_writer` cho **Task Role** (để ghi Parquet vào S3).
   - Lambda `crypto-silver-convergence` dùng `uv` đóng gói kèm `pytz`, ép `SET TimeZone = 'UTC'` trong DuckDB và chuẩn hóa schema Arrow (`align_arrow_to_schema`) trước khi gộp các nguồn `UTC` / `Etc/UTC`.

5. **Khởi chạy Cloud Dashboard (Streamlit + PyAthena):**
   ```powershell
   pip install -r cloud/dashboard/requirements.txt
   $env:AWS_REGION = "ap-southeast-2"
   streamlit run cloud/dashboard/app.py
   ```
