"""
Khởi tạo phiên SparkSession và kết nối PyIceberg REST Catalog trỏ tới MinIO (s3://lakehouse/).
"""

from __future__ import annotations

import os
from typing import Any, Optional
from pyspark.sql import SparkSession


def get_catalog() -> Any:
    """Trả về phiên kết nối PyIceberg REST Catalog trỏ tới s3://lakehouse/."""
    from pyiceberg.catalog import load_catalog

    rest_uri = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
    s3_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "admin")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "password")
    catalog_name = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")

    return load_catalog(
        catalog_name,
        **{
            "type": "rest",
            "uri": rest_uri,
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": s3_access_key,
            "s3.secret-access-key": s3_secret_key,
            "s3.path-style-access": "true",
        },
    )


def get_spark_session(
    app_name: str = "LakehouseCryptoSparkJob",
    master: Optional[str] = None,
) -> SparkSession:
    """Khởi tạo hoặc lấy SparkSession đã cấu hình sẵn Iceberg REST Catalog."""
    rest_uri = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
    s3_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "admin")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "password")
    catalog_name = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")
    warehouse_path = os.getenv("ICEBERG_WAREHOUSE", "s3://lakehouse/")

    builder = (
        SparkSession.builder.appName(app_name)
        # Tiện ích mở rộng Iceberg SQL
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Cấu hình Iceberg REST Catalog
        .config(
            f"spark.sql.catalog.{catalog_name}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{catalog_name}.type", "rest")
        .config(f"spark.sql.catalog.{catalog_name}.uri", rest_uri)
        .config(
            f"spark.sql.catalog.{catalog_name}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse_path)
        .config(f"spark.sql.catalog.{catalog_name}.s3.endpoint", s3_endpoint)
        .config(
            f"spark.sql.catalog.{catalog_name}.s3.path-style-access",
            "true",
        )
        .config(
            f"spark.sql.catalog.{catalog_name}.s3.access-key-id",
            s3_access_key,
        )
        .config(
            f"spark.sql.catalog.{catalog_name}.s3.secret-access-key",
            s3_secret_key,
        )
        .config("spark.sql.defaultCatalog", catalog_name)
        # Cấu hình S3A FileSystem để đọc Parquet trực tiếp/tương thích ngược
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Múi giờ & tối ưu hiệu năng
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", "2500m")
        .config("spark.executor.memory", "2500m")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.iceberg.write.distribution-mode", "range")
        .config("spark.sql.iceberg.write.fanout.enabled", "false")
    )


    if master:
        builder = builder.master(master)

    return builder.getOrCreate()
