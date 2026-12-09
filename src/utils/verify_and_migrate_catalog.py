"""
Kiểm toán đặc tả phân vùng (Partition Spec) và nâng cấp tự động cho các bảng Iceberg.
Đảm bảo tất cả bảng đều tuân thủ nguyên tắc phân vùng days(timestamp),
không phân vùng theo exchange hoặc raw_symbol.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import os
import sys

from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

# Danh sách bảng Iceberg bắt buộc tại kho lưu trữ s3://lakehouse/
REQUIRED_LOCAL_TABLES = {
    "ops.ingestion_manifest": {
        "allowed_specs": [["processed_at_day"]],
        "forbidden_fields": ["exchange", "raw_symbol"],
    },
    "ops.pipeline_audit": {
        "allowed_specs": [["created_at_day"]],
        "forbidden_fields": ["dag_id", "status"],
    },
    "bronze.crypto_bars": {
        "allowed_specs": [["timestamp_day"]],
        "forbidden_fields": ["exchange", "raw_symbol"],
    },
    "silver.bars": {
        "allowed_specs": [["timestamp_day"]],
        "forbidden_fields": ["exchange", "raw_symbol"],
    },
}

TABLE_PARTITION_INVARIANTS = dict(REQUIRED_LOCAL_TABLES)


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


def verify_and_migrate(auto_evolve: bool = True) -> bool:
    """Kiểm tra và tự động loại bỏ các trường phân vùng bị cấm."""
    catalog = get_catalog()
    all_passed = True
    results = []

    print("=" * 80)
    print(f"[{datetime.now(timezone.utc).isoformat()}] KIỂM ĐỊNH PHÂN VÙNG ICEBERG CATALOG")
    print("=" * 80)

    for table_name, rules in TABLE_PARTITION_INVARIANTS.items():
        is_required = table_name in REQUIRED_LOCAL_TABLES
        try:
            tbl = catalog.load_table(table_name)
            current_spec = tbl.spec()
            spec_fields = [f.name for f in current_spec.fields]
            forbidden_present = [f for f in spec_fields if f in rules["forbidden_fields"]]

            status = "PASS"
            note = f"spec_id={current_spec.spec_id}, fields={spec_fields}"

            if forbidden_present:
                if auto_evolve:
                    print(f"[NÂNG CẤP] Bảng {table_name} chứa trường phân vùng bị cấm: {forbidden_present}. Đang loại bỏ...")
                    try:
                        update = tbl.update_spec()
                        for f in forbidden_present:
                            update.remove_field(f)
                        update.commit()
                        tbl = catalog.load_table(table_name)
                        spec_fields = [f.name for f in tbl.spec().fields]
                        status = "EVOLVED"
                        note = f"Đã loại bỏ {forbidden_present} -> hiện tại: {spec_fields}"
                    except Exception as ev_err:
                        status = "FAIL"
                        note = f"Lỗi nâng cấp spec: {ev_err}"
                        all_passed = False
                else:
                    status = "FAIL"
                    note = f"Chứa trường bị cấm {forbidden_present}"
                    all_passed = False
            elif spec_fields not in rules["allowed_specs"]:
                status = "WARN"
                note = f"Các trường {spec_fields} không trùng danh mục chuẩn {rules['allowed_specs']}"

            results.append((table_name, status, note))

        except NoSuchTableError:
            if is_required:
                results.append((table_name, "MISSING", "Bảng bắt buộc chưa tồn tại"))
                all_passed = False
            else:
                results.append((table_name, "SKIP", "Bảng không bắt buộc trên Local"))
        except Exception as e:
            results.append((table_name, "ERROR", str(e)))
            all_passed = False

    print(f"{'Tên Bảng':<30} | {'Trạng Thái':<10} | {'Chi Tiết'}")
    print("-" * 80)
    for tname, status, note in results:
        indicator = "✅" if status in ("PASS", "EVOLVED", "SKIP") else ("⚠️" if status == "WARN" else "❌")
        print(f"{tname:<30} | {indicator} {status:<8} | {note}")
    print("-" * 80)

    if all_passed:
        print("[THÀNH CÔNG] Toàn bộ các bảng Iceberg đều thỏa mãn tiêu chuẩn phân vùng!")
    else:
        print("[THẤT BẠI] Một hoặc nhiều bảng vi phạm quy tắc phân vùng hoặc bị thiếu.")

    return all_passed


def main() -> None:
    parser = argparse.ArgumentParser(description="Kiểm tra và nâng cấp đặc tả phân vùng Iceberg")
    parser.add_argument("--no-evolve", action="store_true", help="Không tự động sửa các bảng vi phạm")
    args = parser.parse_args()

    success = verify_and_migrate(auto_evolve=not args.no_evolve)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
