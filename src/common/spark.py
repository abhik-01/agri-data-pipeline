"""Spark session bootstrap utilities."""

from __future__ import annotations
from typing import Any, cast

from pyspark.sql import SparkSession
from src.common.config import SparkConfig


def build_spark_session(config: SparkConfig) -> SparkSession:
    """Create a SparkSession pre-configured for Iceberg tables."""
    builder = (
        cast(Any, SparkSession.builder)
        .appName(config.app_name)
        .master(config.master)
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(
            f"spark.sql.catalog.{config.catalog_name}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{config.catalog_name}.type", "hadoop")
        .config(f"spark.sql.catalog.{config.catalog_name}.warehouse", config.warehouse_path)
        .config("spark.sql.session.timeZone", config.timezone)
    )

    return builder.getOrCreate()
