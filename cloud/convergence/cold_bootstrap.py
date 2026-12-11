"""One-time Cold Bootstrap: streams Local silver.bars (MinIO) month-by-month into Cloud crypto_silver.bars (S3 + Glue)."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gc
import os
import sys
import time

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

sys.path.insert(0, os.path.dirname(__file__))
from merge_silver_job import align_arrow_to_schema


def generate_monthly_windows(start_year: int = 2021, end_year: int | None = None) -> list[tuple[str, str, str]]:
    if end_year is None:
        end_year = datetime.now(timezone.utc).year
    windows = []
    for yr in range(start_year, end_year + 1):
        for mo in range(1, 13):
            start_iso = f"{yr}-{mo:02d}-01T00:00:00"
            end_iso = f"{yr + 1}-01-01T00:00:00" if mo == 12 else f"{yr}-{mo + 1:02d}-01T00:00:00"
            windows.append((f"{yr}-{mo:02d}", start_iso, end_iso))
    return windows


def get_local_catalog():
    return load_catalog(
        "lakehouse",
        **{
            "type": "rest",
            "uri": os.getenv("ICEBERG_REST_URI", "http://localhost:8181"),
            "s3.endpoint": os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            "s3.access-key-id": os.getenv("MINIO_ROOT_USER", "admin"),
            "s3.secret-access-key": os.getenv("MINIO_ROOT_PASSWORD", "password"),
        },
    )


def get_cloud_catalog(region: str):
    return load_catalog(
        "glue",
        **{
            "type": "glue",
            "client.region": region,
            "s3.region": region,
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Cold Bootstrap Local silver.bars -> Cloud crypto_silver.bars")
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-southeast-2"))
    parser.add_argument("--start-year", type=int, default=2021)
    parser.add_argument("--end-year", type=int, default=datetime.now(timezone.utc).year)
    parser.add_argument("--force-overwrite", action="store_true", help="Overwrite months already present in Cloud")
    args = parser.parse_args()

    local_cat = get_local_catalog()
    cloud_cat = get_cloud_catalog(args.region)

    local_tbl = local_cat.load_table("silver.bars")
    cloud_tbl = cloud_cat.load_table("crypto_silver.bars")
    cloud_schema = cloud_tbl.schema().as_arrow()
    local_tz = "tz" in str(local_tbl.schema().find_field("timestamp").field_type).lower()
    cloud_tz = "tz" in str(cloud_tbl.schema().find_field("timestamp").field_type).lower()
    l_suffix = "+00:00" if local_tz else ""
    c_suffix = "+00:00" if cloud_tz else ""

    windows = generate_monthly_windows(args.start_year, args.end_year)
    total_uploaded = 0
    t_start = time.time()

    for idx, (label, s_iso, e_iso) in enumerate(windows, 1):
        t0 = time.time()
        c_filter = And(GreaterThanOrEqual("timestamp", f"{s_iso}{c_suffix}"), LessThan("timestamp", f"{e_iso}{c_suffix}"))
        existing = cloud_tbl.scan(row_filter=c_filter, selected_fields=("raw_symbol",)).to_arrow()
        if len(existing) > 0 and not args.force_overwrite:
            total_uploaded += len(existing)
            print(f"[{idx}/{len(windows)}: {label}] Skip {len(existing):,} rows already in Cloud (Total: {total_uploaded:,})")
            del existing
            continue

        l_filter = And(GreaterThanOrEqual("timestamp", f"{s_iso}{l_suffix}"), LessThan("timestamp", f"{e_iso}{l_suffix}"))
        arr = local_tbl.scan(row_filter=l_filter).to_arrow()
        if len(arr) == 0:
            del arr
            continue

        aligned = align_arrow_to_schema(arr, cloud_schema)
        del arr
        if len(existing) > 0:
            cloud_tbl.overwrite(aligned, overwrite_filter=c_filter)
            action = "Overwrote"
        else:
            cloud_tbl.append(aligned)
            action = "Appended"

        total_uploaded += len(aligned)
        print(f"[{idx}/{len(windows)}: {label}] {action} {len(aligned):,} rows in {time.time() - t0:.1f}s (Total: {total_uploaded:,})")
        del aligned, existing
        gc.collect()
        pa.default_memory_pool().release_unused()

    print(f"Cold Bootstrap finished: {total_uploaded:,} rows in {time.time() - t_start:.1f}s")


if __name__ == "__main__":
    main()
