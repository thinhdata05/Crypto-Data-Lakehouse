"""
Airflow DAG: Nạp dữ liệu lịch sử Lakehouse (Đa sàn — Local Producer Option 1).
Luồng xử lý:
1. Tiền xử lý nguồn Alpaca (src/preprocessing/alpaca.py)
2. Tiền xử lý nguồn Binance (src/preprocessing/binance.py)
3. Khởi tạo DDL bảng Iceberg Local (sql/ddl/01_create_iceberg_tables.sql)
4. Staging -> Bronze Iceberg (src/pipeline/bronze/raw_to_bronze.py)
5. Bronze -> Silver (src/pipeline/silver/bronze_to_silver.py -> lakehouse.silver.bars)
6. Kiểm định chất lượng dữ liệu Silver (src/pipeline/quality/data_validation.py)

Lưu ý: Local dừng tại tầng Silver (lakehouse.silver.bars); tầng Gold được xử lý trên Cloud.
"""

from datetime import datetime, timedelta
import uuid

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "lakehouse-admin",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def generate_batch_id(**context) -> str:
    batch_id = str(uuid.uuid4())
    print(f"Generated Historical Ingestion Batch ID: {batch_id}")
    return batch_id


with DAG(
    dag_id="lakehouse_historical_backfill",
    default_args=default_args,
    schedule=None,  # Chạy thủ công hoặc kích hoạt qua API
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg", "historical", "backfill", "alpaca", "binance"],
    description="End-to-end multi-exchange historical backfill pipeline from local raw Parquet to Iceberg Silver (lakehouse.silver.bars)",
) as dag:

    start_pipeline = EmptyOperator(task_id="start_pipeline")

    gen_batch_id = PythonOperator(
        task_id="generate_batch_id",
        python_callable=generate_batch_id,
    )

    # 1. Tiền xử lý dữ liệu thô Alpaca
    alpaca_preprocessing = BashOperator(
        task_id="alpaca_source_preprocessing",
        bash_command="""
        set -e
        BATCH_ID="{{ ti.xcom_pull(task_ids='generate_batch_id') }}"
        echo "TASK: Alpaca Source Preprocessing (Batch: $BATCH_ID)"
        docker exec lakehouse-spark-iceberg python3 \
            /home/iceberg/src/preprocessing/alpaca.py \
            --batch-id "$BATCH_ID"
        """,
    )

    # 2. Tiền xử lý dữ liệu thô Binance
    binance_preprocessing = BashOperator(
        task_id="binance_source_preprocessing",
        bash_command="""
        set -e
        BATCH_ID="{{ ti.xcom_pull(task_ids='generate_batch_id') }}"
        echo "TASK: Binance Source Preprocessing (Batch: $BATCH_ID)"
        docker exec lakehouse-spark-iceberg python3 \
            /home/iceberg/src/preprocessing/binance.py \
            --batch-id "$BATCH_ID"
        """,
    )

    # 3. Khởi tạo bảng Iceberg và kiểm tra quy tắc phân vùng
    init_iceberg_tables = BashOperator(
        task_id="init_iceberg_tables",
        bash_command="""
        set -e
        echo "TASK: Initialize DDL and Verify Partition Invariants"
        docker exec lakehouse-spark-iceberg spark-sql -f /home/iceberg/sql/ddl/01_create_iceberg_tables.sql
        docker exec lakehouse-spark-iceberg python3 /home/iceberg/src/utils/verify_and_migrate_catalog.py
        """,
    )

    # 4. Nạp Staging -> Bronze Iceberg
    raw_to_bronze = BashOperator(
        task_id="raw_to_bronze",
        bash_command="""
        set -e
        BATCH_ID="{{ ti.xcom_pull(task_ids='generate_batch_id') }}"
        echo "TASK: Raw Staging -> Iceberg Bronze"
        docker exec lakehouse-spark-iceberg python3 \
            /home/iceberg/src/pipeline/bronze/raw_to_bronze.py \
            --batch-id "$BATCH_ID"
        """,
    )

    # 5. Làm sạch & khử trùng lặp Bronze -> Silver (lakehouse.silver.bars)
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command="""
        set -e
        BATCH_ID="{{ ti.xcom_pull(task_ids='generate_batch_id') }}"
        echo "TASK: Iceberg Bronze -> Silver (lakehouse.silver.bars)"
        docker exec lakehouse-spark-iceberg python3 \
            /home/iceberg/src/pipeline/silver/bronze_to_silver.py \
            --batch-id "$BATCH_ID" \
            --target-table silver.bars
        """,
    )

    # 6. Kiểm định chất lượng dữ liệu trên Silver (Local dừng tại đây)
    run_data_validation = BashOperator(
        task_id="run_data_validation",
        bash_command="""
        set -e
        BATCH_ID="{{ ti.xcom_pull(task_ids='generate_batch_id') }}"
        echo "TASK: Multi-Exchange Data Quality Validation on Silver (silver.bars)"
        docker exec lakehouse-spark-iceberg python3 \
            /home/iceberg/src/pipeline/quality/data_validation.py \
            --run-id "$BATCH_ID" \
            --target-table silver.bars
        """,
    )

    end_pipeline = EmptyOperator(task_id="end_pipeline")

    (
        start_pipeline
        >> gen_batch_id
        >> [alpaca_preprocessing, binance_preprocessing]
        >> init_iceberg_tables
        >> raw_to_bronze
        >> bronze_to_silver
        >> run_data_validation
        >> end_pipeline
    )
